#!/usr/bin/env python3
"""
DIRAC-input Workflow Orchestrator daemon.

Polls a local directory for DIRAC transformation bundles (produced by the
CMSDiracAux translator or any compatible tool), splits them into tasks
using the standalone splitting plugin, and submits one HTCondor micro-agent
job per transformation.

This mirrors the structure of ``orchestrator.py`` but replaces the
ReqMgr2 data source with DIRAC transformation JSON files.
"""
import json
import logging
import os
import time

import yaml

from workflow_orchestrator.dirac_fetcher import (
    discover_transformation_bundles,
    get_unprocessed_bundles,
)
from workflow_orchestrator.dirac_splitter import (
    build_task_records,
    split_transformation,
)

logger = logging.getLogger(__name__)


def load_config(config_path=None):
    """Load orchestrator config from YAML.  Returns dict."""
    if config_path and os.path.isfile(config_path):
        with open(config_path) as f:
            return yaml.safe_load(f) or {}
    return {}


def _persist_task_records(work_dir, transformation_name, task_records):
    """Write task records to ``<work_dir>/tasks.json``."""
    os.makedirs(work_dir, exist_ok=True)
    tasks_path = os.path.join(work_dir, "tasks.json")
    with open(tasks_path, "w") as fh:
        json.dump(task_records, fh, indent=2)
    logger.info("Wrote %d task records to %s", len(task_records), tasks_path)
    return tasks_path


def _persist_transformation(work_dir, bundle):
    """Write the transformation and input-data JSONs into *work_dir*."""
    os.makedirs(work_dir, exist_ok=True)
    transf_path = os.path.join(work_dir, "transformation.json")
    with open(transf_path, "w") as fh:
        json.dump(bundle["transformation"], fh, indent=2)

    input_data_path = os.path.join(work_dir, "inputdata.json")
    with open(input_data_path, "w") as fh:
        json.dump(bundle["input_data"], fh, indent=2)

    return transf_path, input_data_path


def process_bundle(bundle, work_dir, config):
    """
    Process a single DIRAC transformation bundle:
      1. Persist transformation data to work_dir.
      2. Split the transformation into tasks (or use pre-split tasks).
      3. Submit a micro-agent HTCondor job.

    Returns True on success, False on failure.
    """
    name = bundle["name"]
    transformation = bundle["transformation"]
    input_data = bundle["input_data"]

    req_work_dir = os.path.join(work_dir, name)
    os.makedirs(req_work_dir, exist_ok=True)

    # 1. Persist transformation data
    _persist_transformation(req_work_dir, bundle)

    # 2. Split into tasks
    if bundle.get("tasks"):
        task_records = bundle["tasks"]
        logger.info("Using %d pre-split tasks for %s", len(task_records), name)
    else:
        try:
            split_result = split_transformation(transformation, input_data)
            task_records = build_task_records(split_result, name)
            logger.info("Split %s into %d tasks", name, len(task_records))
        except ValueError as exc:
            logger.error("Splitting failed for %s: %s", name, exc)
            return False

    _persist_task_records(req_work_dir, name, task_records)

    # 3. Build a request-like document for the micro-agent submitter
    #    The submitter expects request_name, request_doc, and config.
    plugin_params = transformation.get("PluginParams", {})
    resource_hints = plugin_params.get("ResourceHints", {})

    request_doc = {
        "RequestName": name,
        "TransformationType": transformation.get("Type", "Production"),
        "Plugin": transformation.get("Plugin", "CMSWMCoreSplittingPlugin"),
        "PluginParams": plugin_params,
        "TaskCount": len(task_records),
        "MemoryMB": resource_hints.get("MemoryMB"),
        "CpuCores": resource_hints.get("CpuCores"),
        "GpuRequired": resource_hints.get("RequiresGPU", False),
        "BodyXML": transformation.get("BodyXML", ""),
        "Parameters": transformation.get("Parameters", {}),
    }

    # Write the request doc so the micro agent can read it
    request_path = os.path.join(req_work_dir, "request.json")
    with open(request_path, "w") as fh:
        json.dump(request_doc, fh, indent=2)

    # 4. Submit micro agent (if htcondor submission is configured)
    if not config.get("schedd_name"):
        logger.info(
            "No schedd_name configured; skipping HTCondor submission for %s "
            "(transformation data persisted to %s)",
            name, req_work_dir,
        )
        return True

    try:
        from workflow_orchestrator.micro_agent_submitter import submit_micro_agent
        if submit_micro_agent(
            work_dir=req_work_dir,
            request_name=name,
            request_doc=request_doc,
            config=config,
        ):
            logger.info("Submitted micro agent for %s", name)
            return True
        else:
            logger.warning("Micro agent submission returned False for %s", name)
            return False
    except ImportError:
        logger.warning(
            "htcondor2 not available; skipping submission for %s "
            "(transformation data persisted to %s)",
            name, req_work_dir,
        )
        return True
    except Exception as exc:
        logger.exception("Failed to submit micro agent for %s: %s", name, exc)
        return False


def run_orchestrator(config):
    """
    Main orchestrator loop.

    Polls *input_dir* for DIRAC transformation bundles, splits them,
    and submits micro agents via HTCondor.

    Args:
        config: dict from :func:`load_config`.
    """
    input_dir = os.path.abspath(config.get("input_dir", "input"))
    poll_interval = config.get("poll_interval", 300)
    work_dir = os.path.abspath(config.get("work_dir", "work"))

    os.makedirs(input_dir, exist_ok=True)
    os.makedirs(work_dir, exist_ok=True)

    processed = set()

    while True:
        try:
            bundles = get_unprocessed_bundles(input_dir, processed)
            if not bundles:
                logger.info(
                    "No new transformation bundles in %s", input_dir
                )
            else:
                logger.info("Found %d new bundle(s)", len(bundles))
                for bundle in bundles:
                    try:
                        success = process_bundle(bundle, work_dir, config)
                        if success:
                            processed.add(bundle["name"])
                    except Exception as exc:
                        logger.exception(
                            "Error processing bundle %s: %s",
                            bundle["name"], exc,
                        )
        except Exception as exc:
            logger.exception("Error in orchestrator loop: %s", exc)

        logger.info("Sleeping %d seconds", poll_interval)
        time.sleep(poll_interval)


def run_once(config):
    """
    Single-shot mode: process all bundles in *input_dir* once, then exit.

    Useful for batch processing or CI/CD pipelines.

    Args:
        config: dict from :func:`load_config`.

    Returns:
        list of (name, success) tuples.
    """
    input_dir = os.path.abspath(config.get("input_dir", "input"))
    work_dir = os.path.abspath(config.get("work_dir", "work"))

    os.makedirs(input_dir, exist_ok=True)
    os.makedirs(work_dir, exist_ok=True)

    bundles = discover_transformation_bundles(input_dir)
    results = []
    for bundle in bundles:
        try:
            success = process_bundle(bundle, work_dir, config)
            results.append((bundle["name"], success))
        except Exception as exc:
            logger.exception(
                "Error processing bundle %s: %s", bundle["name"], exc
            )
            results.append((bundle["name"], False))
    return results


def main():
    import argparse

    parser = argparse.ArgumentParser(
        description="DIRAC-input Workflow Orchestrator daemon"
    )
    parser.add_argument(
        "--config",
        default="config/dirac_orchestrator.yaml",
        help="Config file path",
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="Verbose logging"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process all bundles once and exit (no polling loop)",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s: %(message)s",
    )

    config = load_config(args.config)

    if args.once:
        results = run_once(config)
        for name, ok in results:
            status = "OK" if ok else "FAILED"
            print(f"  {name}: {status}")
        print(f"Processed {len(results)} bundle(s)")
    else:
        run_orchestrator(config)


if __name__ == "__main__":
    main()
