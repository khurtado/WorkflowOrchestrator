#!/usr/bin/env python3
"""Tests for the DIRAC-input workflow orchestrator components."""
import json
import os
import sys
import tempfile
import unittest

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "python"))

from workflow_orchestrator.dirac_fetcher import (
    discover_transformation_bundles,
    get_unprocessed_bundles,
    load_single_transformation,
)
from workflow_orchestrator.dirac_splitter import (
    build_task_records,
    split_transformation,
)
from workflow_orchestrator.dirac_orchestrator import (
    load_config,
    process_bundle,
)


# ---------------------------------------------------------------------------
# Sample data helpers
# ---------------------------------------------------------------------------

SAMPLE_TRANSFORMATION = {
    "Name": "TestTransf",
    "Type": "Production",
    "Group": "CMS",
    "Family": "WMCoreInterOp",
    "Plugin": "CMSWMCoreSplittingPlugin",
    "PluginParams": {
        "Mode": "EventBased",
        "EventsPerJob": 100,
        "EventsPerLumi": 100,
        "FilesPerJob": None,
        "LumisPerJob": None,
        "ResourceHints": {
            "MemoryMB": 2000,
            "RequiresGPU": False,
            "TimePerEvent": 1.0,
        },
        "StaticDatasetMode": True,
    },
    "BodyXML": "<Workflow/>",
    "InputData": {
        "LFNs": [
            "/store/test/file_0001.root",
            "/store/test/file_0002.root",
            "/store/test/file_0003.root",
        ]
    },
    "Parameters": {},
}

SAMPLE_INPUT_DATA = {
    "/store/test/file_0001.root": {"events": 100, "se": "T2_TEST_SE"},
    "/store/test/file_0002.root": {"events": 100, "se": "T2_TEST_SE"},
    "/store/test/file_0003.root": {"events": 100, "se": "T2_TEST_SE"},
}


def _write_bundle(tmpdir, transformation=None, input_data=None):
    """Write a transformation bundle into *tmpdir* and return the dir."""
    transformation = transformation or SAMPLE_TRANSFORMATION
    input_data = input_data or SAMPLE_INPUT_DATA
    name = transformation["Name"]

    transf_dir = os.path.join(tmpdir, "Transformations")
    plugin_dir = os.path.join(tmpdir, "PluginInput")
    os.makedirs(transf_dir, exist_ok=True)
    os.makedirs(plugin_dir, exist_ok=True)

    transf_path = os.path.join(transf_dir, f"{name}.transformation.json")
    with open(transf_path, "w") as fh:
        json.dump(transformation, fh)

    input_path = os.path.join(plugin_dir, f"{name}.inputdata.json")
    with open(input_path, "w") as fh:
        json.dump(input_data, fh)

    return tmpdir


# ---------------------------------------------------------------------------
# Tests: dirac_fetcher
# ---------------------------------------------------------------------------

class TestDiracFetcher(unittest.TestCase):

    def test_discover_bundles(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            bundles = discover_transformation_bundles(tmpdir)
            self.assertEqual(len(bundles), 1)
            self.assertEqual(bundles[0]["name"], "TestTransf")
            self.assertIsInstance(bundles[0]["transformation"], dict)
            self.assertIsInstance(bundles[0]["input_data"], dict)
            self.assertIsNone(bundles[0]["tasks"])

    def test_discover_bundles_with_tasks(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            tasks_dir = os.path.join(tmpdir, "Tasks")
            os.makedirs(tasks_dir, exist_ok=True)
            tasks = [{"TaskID": 1, "TaskName": "t1", "LFNs": ["/store/test/file_0001.root"]}]
            with open(os.path.join(tasks_dir, "TestTransf.tasks.json"), "w") as fh:
                json.dump(tasks, fh)
            bundles = discover_transformation_bundles(tmpdir)
            self.assertEqual(len(bundles), 1)
            self.assertIsNotNone(bundles[0]["tasks"])
            self.assertEqual(len(bundles[0]["tasks"]), 1)

    def test_discover_empty_dir(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            bundles = discover_transformation_bundles(tmpdir)
            self.assertEqual(bundles, [])

    def test_missing_input_data(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            transf_dir = os.path.join(tmpdir, "Transformations")
            os.makedirs(transf_dir)
            with open(os.path.join(transf_dir, "Orphan.transformation.json"), "w") as fh:
                json.dump({"Name": "Orphan"}, fh)
            bundles = discover_transformation_bundles(tmpdir)
            self.assertEqual(bundles, [])

    def test_load_single_transformation(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            transf_path = os.path.join(tmpdir, "Transformations", "TestTransf.transformation.json")
            input_path = os.path.join(tmpdir, "PluginInput", "TestTransf.inputdata.json")
            bundle = load_single_transformation(transf_path, input_path)
            self.assertEqual(bundle["name"], "TestTransf")
            self.assertIn("/store/test/file_0001.root", bundle["input_data"])

    def test_get_unprocessed_bundles(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            bundles = get_unprocessed_bundles(tmpdir, set())
            self.assertEqual(len(bundles), 1)
            bundles = get_unprocessed_bundles(tmpdir, {"TestTransf"})
            self.assertEqual(len(bundles), 0)


# ---------------------------------------------------------------------------
# Tests: dirac_splitter
# ---------------------------------------------------------------------------

class TestDiracSplitter(unittest.TestCase):

    def test_event_based_one_per_job(self):
        result = split_transformation(SAMPLE_TRANSFORMATION, SAMPLE_INPUT_DATA)
        self.assertEqual(len(result), 3)
        for se, lfns in result:
            self.assertEqual(se, "T2_TEST_SE")
            self.assertEqual(len(lfns), 1)

    def test_event_based_grouping(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = dict(transf["PluginParams"], EventsPerJob=250)
        result = split_transformation(transf, SAMPLE_INPUT_DATA)
        # 3 files × 100 events each, 250 events/job → 2 tasks
        self.assertEqual(len(result), 2)
        self.assertEqual(len(result[0][1]), 2)  # first task: 2 files
        self.assertEqual(len(result[1][1]), 1)  # second task: 1 file

    def test_event_based_all_in_one(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = dict(transf["PluginParams"], EventsPerJob=1000)
        result = split_transformation(transf, SAMPLE_INPUT_DATA)
        self.assertEqual(len(result), 1)
        self.assertEqual(len(result[0][1]), 3)

    def test_file_based(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {
            "Mode": "FileBased",
            "FilesPerJob": 2,
        }
        result = split_transformation(transf, SAMPLE_INPUT_DATA)
        self.assertEqual(len(result), 2)
        self.assertEqual(len(result[0][1]), 2)
        self.assertEqual(len(result[1][1]), 1)

    def test_lumi_based(self):
        input_data = {
            "/store/test/f1.root": {"lumis": 5, "se": "SE_A"},
            "/store/test/f2.root": {"lumis": 5, "se": "SE_A"},
            "/store/test/f3.root": {"lumis": 5, "se": "SE_A"},
            "/store/test/f4.root": {"lumis": 5, "se": "SE_A"},
        }
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {
            "Mode": "LumiBased",
            "LumisPerJob": 15,
        }
        result = split_transformation(transf, input_data)
        # 4 files × 5 lumis, 15 lumis/job → first 3 fit (15), 4th starts new task
        self.assertEqual(len(result), 2)

    def test_event_aware_lumi_based_events(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {
            "Mode": "EventAwareLumiBased",
            "EventsPerJob": 200,
        }
        result = split_transformation(transf, SAMPLE_INPUT_DATA)
        self.assertEqual(len(result), 2)

    def test_event_aware_lumi_based_lumis(self):
        input_data = {
            "/store/test/f1.root": {"lumis": 5, "se": "SE_A"},
            "/store/test/f2.root": {"lumis": 5, "se": "SE_A"},
        }
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {
            "Mode": "EventAwareLumiBased",
            "LumisPerJob": 8,
        }
        result = split_transformation(transf, input_data)
        self.assertEqual(len(result), 2)

    def test_unsupported_mode(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {"Mode": "NoSuchMode"}
        with self.assertRaises(ValueError):
            split_transformation(transf, SAMPLE_INPUT_DATA)

    def test_empty_input(self):
        with self.assertRaises(ValueError):
            split_transformation(SAMPLE_TRANSFORMATION, {})

    def test_missing_events_per_job(self):
        transf = dict(SAMPLE_TRANSFORMATION)
        transf["PluginParams"] = {"Mode": "EventBased"}
        with self.assertRaises(ValueError):
            split_transformation(transf, SAMPLE_INPUT_DATA)

    def test_build_task_records(self):
        split_result = [
            ("SE_A", ["/store/test/f1.root"]),
            ("SE_B", ["/store/test/f2.root", "/store/test/f3.root"]),
        ]
        records = build_task_records(split_result, "MyTransf")
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["TaskID"], 1)
        self.assertEqual(records[0]["TaskName"], "MyTransf_task_0001")
        self.assertEqual(records[0]["StorageElement"], "SE_A")
        self.assertEqual(records[1]["InputData"]["LFNCount"], 2)

    def test_multi_se_splitting(self):
        input_data = {
            "/store/test/f1.root": {"events": 100, "se": "SE_A"},
            "/store/test/f2.root": {"events": 100, "se": "SE_B"},
            "/store/test/f3.root": {"events": 100, "se": "SE_A"},
        }
        result = split_transformation(SAMPLE_TRANSFORMATION, input_data)
        # SE_A has 2 files (200 events, 100/job → 2 tasks)
        # SE_B has 1 file (100 events → 1 task)
        self.assertEqual(len(result), 3)
        ses = [se for se, _ in result]
        self.assertIn("SE_A", ses)
        self.assertIn("SE_B", ses)

    def test_list_input_format(self):
        input_data = [
            {"lfn": "/store/test/f1.root", "events": 100, "se": "SE_A"},
            {"lfn": "/store/test/f2.root", "events": 100, "se": "SE_A"},
        ]
        result = split_transformation(SAMPLE_TRANSFORMATION, input_data)
        self.assertEqual(len(result), 2)

    def test_none_events_fallback(self):
        """Files without event metadata are treated as one full job unit."""
        input_data = {
            "/store/test/f1.root": {"se": "SE_A"},
            "/store/test/f2.root": {"se": "SE_A"},
        }
        result = split_transformation(SAMPLE_TRANSFORMATION, input_data)
        self.assertEqual(len(result), 2)


# ---------------------------------------------------------------------------
# Tests: dirac_orchestrator
# ---------------------------------------------------------------------------

class TestDiracOrchestrator(unittest.TestCase):

    def test_load_config_missing(self):
        cfg = load_config("/nonexistent/path.yaml")
        self.assertEqual(cfg, {})

    def test_load_config_valid(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as fh:
            fh.write("input_dir: /tmp/test_input\npoll_interval: 60\n")
            fh.flush()
            cfg = load_config(fh.name)
        os.unlink(fh.name)
        self.assertEqual(cfg["input_dir"], "/tmp/test_input")
        self.assertEqual(cfg["poll_interval"], 60)

    def test_process_bundle_no_htcondor(self):
        """process_bundle should succeed even when htcondor is unavailable."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            bundles = discover_transformation_bundles(tmpdir)
            self.assertEqual(len(bundles), 1)

            work_dir = os.path.join(tmpdir, "work")
            config = {}
            success = process_bundle(bundles[0], work_dir, config)
            self.assertTrue(success)

            # Check that transformation data was persisted
            req_work = os.path.join(work_dir, "TestTransf")
            self.assertTrue(os.path.isfile(os.path.join(req_work, "transformation.json")))
            self.assertTrue(os.path.isfile(os.path.join(req_work, "inputdata.json")))
            self.assertTrue(os.path.isfile(os.path.join(req_work, "tasks.json")))
            self.assertTrue(os.path.isfile(os.path.join(req_work, "request.json")))

            # Verify tasks.json content
            with open(os.path.join(req_work, "tasks.json")) as fh:
                tasks = json.load(fh)
            self.assertEqual(len(tasks), 3)
            self.assertEqual(tasks[0]["TaskName"], "TestTransf_task_0001")

    def test_process_bundle_with_presplit_tasks(self):
        """process_bundle should use pre-split tasks if available."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _write_bundle(tmpdir)
            tasks_dir = os.path.join(tmpdir, "Tasks")
            os.makedirs(tasks_dir)
            presplit_tasks = [
                {"TaskID": 1, "TaskName": "custom_task_1", "LFNs": ["/store/test/file_0001.root"]},
                {"TaskID": 2, "TaskName": "custom_task_2", "LFNs": ["/store/test/file_0002.root", "/store/test/file_0003.root"]},
            ]
            with open(os.path.join(tasks_dir, "TestTransf.tasks.json"), "w") as fh:
                json.dump(presplit_tasks, fh)

            bundles = discover_transformation_bundles(tmpdir)
            work_dir = os.path.join(tmpdir, "work")
            success = process_bundle(bundles[0], work_dir, {})
            self.assertTrue(success)

            with open(os.path.join(work_dir, "TestTransf", "tasks.json")) as fh:
                tasks = json.load(fh)
            self.assertEqual(len(tasks), 2)
            self.assertEqual(tasks[0]["TaskName"], "custom_task_1")


# ---------------------------------------------------------------------------
# Tests with real sample data from CMSDiracAux
# ---------------------------------------------------------------------------

class TestWithSampleData(unittest.TestCase):

    SAMPLE_DIR = os.path.join(
        os.path.dirname(__file__), "..", "samples", "dirac"
    )

    def test_discover_sample_bundles(self):
        if not os.path.isdir(self.SAMPLE_DIR):
            self.skipTest("Sample DIRAC data not found")
        bundles = discover_transformation_bundles(self.SAMPLE_DIR)
        self.assertGreater(len(bundles), 0)
        for b in bundles:
            self.assertIn("transformation", b)
            self.assertIn("input_data", b)

    def test_split_sample_bundle(self):
        if not os.path.isdir(self.SAMPLE_DIR):
            self.skipTest("Sample DIRAC data not found")
        bundles = discover_transformation_bundles(self.SAMPLE_DIR)
        self.assertGreater(len(bundles), 0)
        bundle = bundles[0]
        result = split_transformation(
            bundle["transformation"], bundle["input_data"]
        )
        self.assertGreater(len(result), 0)
        for se, lfns in result:
            self.assertIsInstance(se, str)
            self.assertIsInstance(lfns, list)
            self.assertGreater(len(lfns), 0)

    def test_end_to_end_sample(self):
        if not os.path.isdir(self.SAMPLE_DIR):
            self.skipTest("Sample DIRAC data not found")
        bundles = discover_transformation_bundles(self.SAMPLE_DIR)
        self.assertGreater(len(bundles), 0)
        bundle = bundles[0]

        with tempfile.TemporaryDirectory() as work_dir:
            success = process_bundle(bundle, work_dir, {})
            self.assertTrue(success)
            name = bundle["name"]
            self.assertTrue(
                os.path.isfile(os.path.join(work_dir, name, "tasks.json"))
            )


if __name__ == "__main__":
    unittest.main()
