#!/usr/bin/env python3
"""
Standalone DIRAC-style splitting plugin for the Workflow Orchestrator.

Splits a DIRAC transformation's input data into task records based on
the plugin parameters (Mode, EventsPerJob, FilesPerJob, LumisPerJob).

This is a self-contained implementation that does **not** require the
DIRAC framework.  It mirrors the splitting logic from
``CMSDirac.TransformationSystem.Agent.TransformationPlugin`` so the
orchestrator can run without a live DIRAC server.

Supported splitting modes:
  - EventBased   – group LFNs so cumulative events ≤ EventsPerJob
  - FileBased    – group LFNs in chunks of FilesPerJob
  - LumiBased    – group LFNs so cumulative lumis ≤ LumisPerJob
  - EventAwareLumiBased – EventBased if EventsPerJob set, else LumiBased
"""
import logging

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _safe_int(value):
    """Return *value* as ``int``, or ``None`` if conversion fails."""
    if value in (None, "", False):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _extract_se(meta):
    """Best-effort extraction of a storage-element string from *meta*."""
    for key in ("se", "SE"):
        val = meta.get(key)
        if val:
            return str(val)
    for key in ("SEs", "Replicas", "ReplicaSEs"):
        val = meta.get(key)
        if isinstance(val, (list, tuple)) and val:
            return str(val[0])
        if isinstance(val, dict) and val:
            return str(next(iter(val)))
    return "UnknownSE"


def _normalize_input_data(input_data):
    """
    Normalise various input-data shapes into a flat list of records::

        [{"lfn": str, "se": str, "events": int|None, "lumis": int|None}, ...]

    Accepted shapes:
      1. dict keyed by LFN  (``{"/store/…": {"events": 100, "se": "…"}, …}``)
      2. list of dicts       (``[{"lfn": "/store/…", "events": 100}, …]``)
    """
    records = []

    if isinstance(input_data, dict):
        for lfn, meta in input_data.items():
            if not isinstance(meta, dict):
                meta = {}
            records.append({
                "lfn": lfn,
                "se": _extract_se(meta),
                "events": _safe_int(meta.get("events", meta.get("Events"))),
                "lumis": _safe_int(meta.get("lumis", meta.get("Lumis"))),
            })
    elif isinstance(input_data, list):
        for entry in input_data:
            if not isinstance(entry, dict):
                continue
            lfn = entry.get("lfn")
            if not lfn:
                continue
            records.append({
                "lfn": lfn,
                "se": _extract_se(entry),
                "events": _safe_int(entry.get("events", entry.get("Events"))),
                "lumis": _safe_int(entry.get("lumis", entry.get("Lumis"))),
            })

    return records


def _group_by_se(records):
    """Return ``{se: [record, …]}``."""
    grouped = {}
    for rec in records:
        grouped.setdefault(rec["se"], []).append(rec)
    return grouped


# ---------------------------------------------------------------------------
# Splitting implementations
# ---------------------------------------------------------------------------

def _split_event_based(records, events_per_job):
    """Group LFNs so cumulative events per task ≤ *events_per_job*."""
    tasks = []
    for se, se_records in _group_by_se(records).items():
        current_lfns = []
        current_events = 0
        for rec in se_records:
            ev = rec["events"] if rec["events"] is not None else events_per_job
            if current_lfns and (current_events + ev > events_per_job):
                tasks.append((se, list(current_lfns)))
                current_lfns = []
                current_events = 0
            current_lfns.append(rec["lfn"])
            current_events += ev
        if current_lfns:
            tasks.append((se, list(current_lfns)))
    return tasks


def _split_file_based(records, files_per_job):
    """Group LFNs in fixed-size chunks of *files_per_job*."""
    tasks = []
    for se, se_records in _group_by_se(records).items():
        chunk = []
        for rec in se_records:
            chunk.append(rec["lfn"])
            if len(chunk) >= files_per_job:
                tasks.append((se, list(chunk)))
                chunk = []
        if chunk:
            tasks.append((se, list(chunk)))
    return tasks


def _split_lumi_based(records, lumis_per_job):
    """Group LFNs so cumulative lumis per task ≤ *lumis_per_job*."""
    tasks = []
    for se, se_records in _group_by_se(records).items():
        current_lfns = []
        current_lumis = 0
        for rec in se_records:
            lu = rec["lumis"] if rec["lumis"] is not None else lumis_per_job
            if current_lfns and (current_lumis + lu > lumis_per_job):
                tasks.append((se, list(current_lfns)))
                current_lfns = []
                current_lumis = 0
            current_lfns.append(rec["lfn"])
            current_lumis += lu
        if current_lfns:
            tasks.append((se, list(current_lfns)))
    return tasks


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def split_transformation(transformation, input_data):
    """
    Split a DIRAC transformation into ``(se, [lfn, …])`` task tuples.

    Args:
        transformation: parsed ``<Name>.transformation.json`` dict.
        input_data:     parsed ``<Name>.inputdata.json`` (dict or list).

    Returns:
        list of ``(storage_element, [lfn, …])`` tuples on success.

    Raises:
        ValueError: when required plugin parameters are missing or the
            splitting mode is unsupported.
    """
    params = transformation.get("PluginParams", {})
    mode = params.get("Mode", "EventBased")

    records = _normalize_input_data(input_data)
    if not records:
        raise ValueError("No input records after normalisation")

    if mode == "EventBased":
        epj = _safe_int(params.get("EventsPerJob"))
        if not epj or epj <= 0:
            raise ValueError("EventBased splitting requires a positive EventsPerJob")
        return _split_event_based(records, epj)

    if mode == "FileBased":
        fpj = _safe_int(params.get("FilesPerJob"))
        if not fpj or fpj <= 0:
            raise ValueError("FileBased splitting requires a positive FilesPerJob")
        return _split_file_based(records, fpj)

    if mode == "LumiBased":
        lpj = _safe_int(params.get("LumisPerJob"))
        if not lpj or lpj <= 0:
            raise ValueError("LumiBased splitting requires a positive LumisPerJob")
        return _split_lumi_based(records, lpj)

    if mode == "EventAwareLumiBased":
        epj = _safe_int(params.get("EventsPerJob"))
        if epj and epj > 0:
            return _split_event_based(records, epj)
        lpj = _safe_int(params.get("LumisPerJob"))
        if lpj and lpj > 0:
            return _split_lumi_based(records, lpj)
        raise ValueError(
            "EventAwareLumiBased requires EventsPerJob or LumisPerJob"
        )

    raise ValueError(f"Unsupported splitting mode: {mode!r}")


def build_task_records(split_result, transformation_name):
    """
    Convert the raw split result into a list of task-record dicts.

    Each record contains:
        TaskID, TaskName, TransformationName, StorageElement, LFNs,
        InputData.LFNCount

    Args:
        split_result: list of ``(se, [lfn, …])`` from :func:`split_transformation`.
        transformation_name: the transformation's ``Name`` field.

    Returns:
        list of task-record dicts.
    """
    tasks = []
    for idx, (se, lfns) in enumerate(split_result, start=1):
        tasks.append({
            "TaskID": idx,
            "TaskName": f"{transformation_name}_task_{idx:04d}",
            "TransformationName": transformation_name,
            "StorageElement": se,
            "LFNs": lfns,
            "InputData": {
                "LFNCount": len(lfns),
            },
        })
    return tasks
