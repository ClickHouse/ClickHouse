import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from ci.jobs import performance_tests as job
from ci.jobs.scripts import performance_selection
from ci.jobs.scripts.find_tests import GitHubUnavailableError
from ci.praktika._environment import _Environment
from ci.praktika.cidb import CIDBTimeoutError
from ci.praktika.result import Result
from ci.praktika.settings import Settings


class PerformanceSelectionResultTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.selection_path = Path(directory.name) / "performance_selection.json"
        self.info = Mock(
            job_name="Performance Comparison (arm_release, master_head, 2/6)",
            pr_number=1,
            is_local_run=False,
        )
        self.info.get_changed_files.return_value = []
        args = SimpleNamespace(
            test_options="arm_release,master_head,2/6", reference_path="local", test=None
        )
        for target, attribute, value in (
            (_Environment, "get", Mock(return_value=SimpleNamespace(JOB_NAME=self.info.job_name))),
            (Settings, "TEMP_DIR", directory.name),
            (job, "temp_dir", directory.name),
            (job, "TABLE_ENGINE", None),
            (job, "parse_args", Mock(return_value=args)),
            (job, "Info", Mock(return_value=self.info)),
            (job, "job_end", Mock(return_value=None)),
            (job.test_discovery, "list_test_files", Mock(return_value=["one.xml"])),
            (job.test_discovery, "changed_tests", Mock(return_value=[])),
            (performance_selection, "pr_shards", Mock(return_value=6)),
            (performance_selection, "full_suite_reason", Mock(return_value=None)),
            (Result, "to_stdout_formatted", Mock(return_value="")),
        ):
            patcher = patch.object(target, attribute, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_selection(self, *, error=None):
        name = self.info.job_name
        Result(name=name, status=Result.Status.RUNNING).dump()
        with patch.object(
            performance_selection,
            "load_perf_prehook_selection",
            side_effect=error,
            return_value=(["one.xml"], {}),
        ), self.assertRaises(SystemExit) as exit_context:
            job.main()

        result = Result.from_fs(name)
        self.assertTrue(result.is_completed())
        self.assertEqual(exit_context.exception.code, 0 if result.is_ok() else 1)
        return result

    def test_unavailable(self):
        for exception in (GitHubUnavailableError, CIDBTimeoutError):
            with self.subTest(exception=exception):
                result = self.run_selection(error=exception("offline"))
                self.assertEqual(result.status, Result.Status.SKIPPED)
                self.assertIn("offline", result.info)
                self.info.add_workflow_warning.assert_called_with(result.info)
                self.assertEqual(result.ext["comment"], "Test selection unavailable, rerun to test")
                self.assertTrue(result.ext["do_not_cache"])

    def test_selection_error(self):
        error = ValueError("invalid selection")
        error.selection_diagnostics = {"reason": "bad input"}
        result = self.run_selection(error=error)
        self.assertEqual(result.status, Result.Status.ERROR)
        self.assertIn("ValueError: invalid selection", result.info)
        self.assertIn(str(self.selection_path), result.files)
        self.assertEqual(json.loads(self.selection_path.read_text()), error.selection_diagnostics)

    def test_empty_shard(self):
        result = self.run_selection()
        self.assertEqual(result.status, Result.Status.OK)
        self.assertEqual(result.name, self.info.job_name)
        self.assertEqual(result.results[0].info, "No selected tests assigned to this shard")
        self.assertIn(str(self.selection_path), result.results[0].files)
        self.assertEqual(json.loads(self.selection_path.read_text())["shard_tests"], [])
