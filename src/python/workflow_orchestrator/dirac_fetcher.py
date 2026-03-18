#!/usr/bin/env python3
"""
Fetch and load DIRAC transformation bundles from a local directory.

Expects a directory structure produced by the CMSDiracAux translator (wmc2transf.py
+ runLocalTransformation.py), or any directory containing:

  Transformations/<Name>.transformation.json
  PluginInput/<Name>.inputdata.json
  Tasks/<Name>.tasks.json          (optional, pre-split)

Each bundle is identified by the transformation Name field.
"""
import json
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)


def read_json(path):
    """Read and return parsed JSON from *path*."""
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def discover_transformation_bundles(input_dir):
    """
    Scan *input_dir* for DIRAC transformation bundles.

    Looks for ``Transformations/*.transformation.json`` files and pairs each
    with its corresponding ``PluginInput/*.inputdata.json`` (required) and
    ``Tasks/*.tasks.json`` (optional).

    Returns a list of dicts, each with keys:
        name               – transformation name
        transformation     – parsed transformation dict
        transformation_path – path to transformation JSON
        input_data         – parsed input-data dict (LFN -> metadata)
        input_data_path    – path to input-data JSON
        tasks              – parsed pre-split tasks list, or None
        tasks_path         – path to tasks JSON, or None
    """
    input_dir = Path(input_dir)
    transf_dir = input_dir / "Transformations"
    plugin_dir = input_dir / "PluginInput"
    tasks_dir = input_dir / "Tasks"

    if not transf_dir.is_dir():
        logger.warning("No Transformations/ directory in %s", input_dir)
        return []

    bundles = []
    for transf_path in sorted(transf_dir.glob("*.transformation.json")):
        name = transf_path.name.replace(".transformation.json", "")
        transf_doc = read_json(transf_path)

        # Input data is required
        input_data_path = plugin_dir / f"{name}.inputdata.json"
        if not input_data_path.is_file():
            logger.warning(
                "Skipping %s: no matching PluginInput/%s.inputdata.json",
                name, name,
            )
            continue
        input_data = read_json(input_data_path)

        # Pre-split tasks are optional
        tasks_path = tasks_dir / f"{name}.tasks.json"
        tasks = None
        if tasks_path.is_file():
            tasks = read_json(tasks_path)

        bundles.append({
            "name": name,
            "transformation": transf_doc,
            "transformation_path": str(transf_path),
            "input_data": input_data,
            "input_data_path": str(input_data_path),
            "tasks": tasks,
            "tasks_path": str(tasks_path) if tasks is not None else None,
        })

    return bundles


def load_single_transformation(transformation_path, input_data_path,
                                tasks_path=None):
    """
    Load a single DIRAC transformation bundle from explicit file paths.

    Args:
        transformation_path: Path to ``<Name>.transformation.json``
        input_data_path:     Path to ``<Name>.inputdata.json``
        tasks_path:          Optional path to ``<Name>.tasks.json``

    Returns:
        dict with the same shape as entries from
        :func:`discover_transformation_bundles`.
    """
    transf_doc = read_json(transformation_path)
    input_data = read_json(input_data_path)
    name = transf_doc.get("Name", Path(transformation_path).stem.replace(
        ".transformation", ""))

    tasks = None
    if tasks_path and os.path.isfile(tasks_path):
        tasks = read_json(tasks_path)

    return {
        "name": name,
        "transformation": transf_doc,
        "transformation_path": str(transformation_path),
        "input_data": input_data,
        "input_data_path": str(input_data_path),
        "tasks": tasks,
        "tasks_path": str(tasks_path) if tasks is not None else None,
    }


def get_unprocessed_bundles(input_dir, processed_set):
    """
    Return bundles from *input_dir* whose name is not in *processed_set*.

    This allows the orchestrator to track which transformations have already
    been submitted and skip them on subsequent poll cycles.
    """
    all_bundles = discover_transformation_bundles(input_dir)
    return [b for b in all_bundles if b["name"] not in processed_set]
