import copy
import dataclasses
import datetime
import errno
import glob
import io
import json
import os
import random
import re
import sys
import time
import traceback
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Union

from ._environment import _Environment
from .event import Event
from .s3 import S3
from .settings import Settings
from .usage import ComputeUsage, PipelineUtilization, StorageUsage
from .utils import ContextManager, MetaClasses, Shell, Utils

from .info import Info


class _Colors:
    """ANSI color codes for terminal output"""

    RESET = "\033[0m"
    BOLD = "\033[1m"
    GREEN = "\033[92m"
    RED = "\033[91m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"


@dataclasses.dataclass
class Result(MetaClasses.Serializable):
    """
    Represents the outcome of a workflow/job/task or any operation, along with associated metadata.

    This class supports nesting of results to represent tasks with sub-tasks, and includes
    various attributes to track status, timing, files, and links.

    Attributes:
        name (str): The name of the task.
        status (str): The current status of the task. Should be one of the values defined in the Status class.
        start_time (Optional[float]): The start time of the task in Unix timestamp format. None if not started.
        duration (Optional[float]): The duration of the task in seconds. None if not completed.
        results (List[Result]): A list of sub-results representing nested tasks.
        files (List[str]): A list of file paths or names related to the result.
        links (List[str]): A list of URLs related to the result (e.g., links to reports or resources).
        info (str): Additional information about the result. Free-form text.

    Inner Class:
        Status: Defines possible statuses for the result.
    """

    class Status:
        # Outcome statuses (used for both job-level and sub-result/test-level results)
        OK = "OK"
        FAIL = "FAIL"
        SKIPPED = "SKIPPED"
        ERROR = "ERROR"
        UNKNOWN = "UNKNOWN"
        XFAIL = "XFAIL"  # expected failure: test failed as expected, not a problem
        XPASS = "XPASS"  # unexpected pass: test was expected to fail but passed
        # Lifecycle statuses (used for job-level and workflow-level results)
        PENDING = "PENDING"
        RUNNING = "RUNNING"
        DROPPED = "DROPPED"

    class GHStatus:
        """GitHub commit status API values — the only four strings GH accepts."""

        PENDING = "pending"
        SUCCESS = "success"
        FAILURE = "failure"
        ERROR = "error"

    class Label:
        OK_ON_RETRY = "retry_ok"
        FAILED_ON_RETRY = "retry_failed"
        BLOCKER = "blocker"
        ISSUE = "issue"
        INFRA = "infra"
        XFAIL = "xfail"
        CIDB = "cidb"
        SETTING_VALUE = "setting"
        FLAKY = "flaky"
        REPRODUCIBLE = "reproducible"
        LOG_CHECK = "log_check"

    # Default hints rendered as a hover tooltip in praktika.html.
    # Looked up automatically when set_label is called without an explicit hint.
    LABEL_HINTS = {
        Label.OK_ON_RETRY: "Test failed initially but passed on retry",
        Label.FAILED_ON_RETRY: "Test failed both on the first run and on retry",
        Label.BLOCKER: "Blocks the merge regardless if a known issue is matched (sanitizer/fatal in server logs, etc.)",
        Label.ISSUE: "A known open GitHub issue matches this failure",
        Label.INFRA: "Infrastructure error",
        Label.XFAIL: "Expected to fail (bugfix validation inverts the status)",
        Label.CIDB: "Failure history for this test in the CI database",
        Label.SETTING_VALUE: "Failure caused by a specific randomized setting value",
        Label.FLAKY: "Failure is reproducible in less than 100% of reruns",
        Label.REPRODUCIBLE: "Failure is reproducible in 100% of reruns",
        Label.LOG_CHECK: "Server-log / runner health check, not a test case (excluded from bugfix-validation inversion)",
    }

    name: str
    status: str
    start_time: Optional[float] = None
    duration: Optional[float] = None
    results: List["Result"] = dataclasses.field(default_factory=list)
    files: List[Union[str, Path]] = dataclasses.field(default_factory=list)
    links: List[str] = dataclasses.field(default_factory=list)
    info: str = ""
    ext: Dict[str, Any] = dataclasses.field(default_factory=dict)

    @staticmethod
    def create_from(
        name="",
        results: List["Result"] = None,
        stopwatch: Utils.Stopwatch = None,
        status="",
        files=None,
        assets=None,
        info: Union[List[str], str] = "",
        with_info_from_results=False,
        links=None,
        labels=None,
        info_extractor: Optional[Callable[[str], Optional[str]]] = None,
    ) -> "Result":
        if isinstance(status, bool):
            status = Result.Status.OK if status else Result.Status.FAIL
        if not results and not status:
            print("WARNING: No results and no status provided - setting status to error")
            status = Result.Status.ERROR
        if not name:
            name = _Environment.get().JOB_NAME
        start_time = None
        duration = None
        if not stopwatch:
            try:
                preresult = Result.from_fs(name=name)
                start_time = preresult.start_time
                duration = datetime.datetime.now().timestamp() - preresult.start_time
            except Exception:
                print(f"WARNING: Failed to get start time for [{name}] - start time and duration won't be set")
        else:
            start_time = stopwatch.start_time
            duration = stopwatch.duration

        result_status = status or Result.Status.OK
        infos = []
        if info:
            if isinstance(info, str):
                infos += [info]
            else:
                infos += info
        if results and not status:
            for result in results:
                if result.status in (
                    Result.Status.OK,
                    Result.Status.SKIPPED,
                    Result.Status.XFAIL,
                ):
                    continue
                elif result.status in (Result.Status.ERROR,):
                    result_status = Result.Status.ERROR
                    break
                elif result.status in (
                    Result.Status.FAIL,
                    Result.Status.UNKNOWN,
                    Result.Status.XPASS,
                ):
                    result_status = Result.Status.FAIL
                else:
                    Utils.raise_with_error(f"Unexpected result status [{result.status}] for [{result.name}]")
        if results and with_info_from_results:
            for result in results:
                if result.info:
                    infos.append(f"{result.name}: {result.info}")
        # A fabric method like create_from has no command output of its own. When an
        # info_extractor is given and the result is failing, run it over the whole job
        # log (Settings.RUN_LOG) so the same text -> info extractor used by
        # from_commands_run can still surface the error here.
        if info_extractor is not None and result_status not in (
            Result.Status.OK,
            Result.Status.SKIPPED,
            Result.Status.XFAIL,
        ):
            try:
                with open(Settings.RUN_LOG, "r", encoding="utf-8", errors="ignore") as f:
                    job_output = f.read()
                extracted = info_extractor(job_output)
            except FileNotFoundError:
                extracted = None
            if extracted:
                infos.append(extracted)
        result = Result(
            name=name,
            status=result_status,
            start_time=start_time,
            duration=duration,
            info="\n".join(infos) if infos else "",
            results=results or [],
            files=files or [],
            links=links or [],
        )
        if assets:
            result.ext["assets"] = list(assets)
        if isinstance(labels, str):
            labels = [labels]
        for label in labels or []:
            result.set_label(label)
        return result

    @staticmethod
    def get():
        return Result.from_fs(_Environment.get().JOB_NAME)

    @staticmethod
    def get_workflow_result():
        """
        Returns the latest workflow result, if available on fs
        :return:
        """
        return Result.from_fs(_Environment.get().WORKFLOW_NAME)

    def is_completed(self):
        return self.status not in (Result.Status.PENDING, Result.Status.RUNNING)

    def is_skipped(self):
        return self.status in (Result.Status.SKIPPED,)

    def is_dropped(self):
        return self.status in (Result.Status.DROPPED,)

    def is_running(self):
        return self.status in (Result.Status.RUNNING,)

    def is_pending(self):
        return self.status in (Result.Status.PENDING,)

    def is_ok(self):
        return self.status in (
            Result.Status.OK,
            Result.Status.SKIPPED,
            Result.Status.XFAIL,
        )

    def is_success(self):
        return self.status in (Result.Status.OK, Result.Status.XFAIL)

    def is_failure(self):
        return self.status in (Result.Status.FAIL, Result.Status.XPASS)

    def is_error(self):
        return self.status in (Result.Status.ERROR,)

    def _dump_if_persisted(self) -> "Result":
        """Dump only if a result file already exists on disk.

        Setters use this so that job-level results (already dumped by `complete_job`
        or `copy_result_to_s3`) are kept up-to-date, while sub-results (tasks) never
        create their own files — avoiding `OSError: File name too long` when a result
        name is derived from a long error message.

        The file may hold checkpointed test results, so it is rewritten with
        `dump_atomically`: a job killed mid-write keeps the previous content.
        """
        try:
            exists = Path(self.file_name()).is_file()
        except OSError as e:
            if e.errno == errno.ENAMETOOLONG:
                return self
            raise
        if exists:
            self.dump_atomically()
        return self

    def set_status(self, status) -> "Result":
        self.status = status
        self._dump_if_persisted()
        return self

    def set_success(self) -> "Result":
        return self.set_status(Result.Status.OK)

    def set_failed(self) -> "Result":
        return self.set_status(Result.Status.FAIL)

    def set_error(self) -> "Result":
        return self.set_status(Result.Status.ERROR)

    def set_results(self, results: List["Result"]) -> "Result":
        self.results = results
        self._dump_if_persisted()
        return self

    def set_files(self, files, strict=True) -> "Result":
        if isinstance(files, (str, Path)):
            files = [files]
        if strict:
            for file in files:
                assert Path(file).is_file(), f"Not valid file [{file}] from file list [{files}]"
        if not self.files:
            self.files = []
        for file in self.files:
            if file in files:
                print(f"WARNING: File [{file}] is already present in Result [{self.name}] - skip")
                files.remove(file)
        self.files += files
        self._dump_if_persisted()
        return self

    def set_assets(self, assets) -> "Result":
        if isinstance(assets, (str, Path)):
            assets = [assets]
        self.ext["assets"] = [str(asset) for asset in assets]
        self._dump_if_persisted()
        return self

    def set_on_error_hook(self, hook: str) -> "Result":
        """
        Sets a bash script to execute when the job encounters a critical error.

        This hook runs on job-level failures such as:
        - Hard timeout exceeded
        - Job killed or terminated by the system
        - Infrastructure failures

        The hook script should handle cleanup, log collection, or any other
        recovery actions needed before the job terminates.

        Args:
            hook: Bash script/commands to execute on error

        Returns:
            Self for method chaining
        """
        self.ext["on_error_hook"] = hook
        return self

    def get_on_error_hook(self) -> str:
        return self.ext.get("on_error_hook", "")

    def set_info(self, info: str) -> "Result":
        if self.info:
            self.info += "\n"
        self.info += info
        self._dump_if_persisted()
        return self

    def add_warning(self, message: str) -> "Result":
        """
        Add a warning message to this result only.

        The message is stored in ``self.ext["warnings"]`` as
        ``{"message": str, "from": str}`` and rendered as a notification panel
        on the report page for this specific result (workflow, job, sub-task,
        or test).  It is **not** propagated to parent or child results — use
        ``Info.add_workflow_warning`` when the message should appear on the job
        level and be propagated to the top (workflow) level.
        """
        self.ext.setdefault("warnings", []).append({"message": message, "from": self.name})
        self._dump_if_persisted()
        return self

    def add_error(self, message: str) -> "Result":
        """
        Add an error message to this result only.

        See ``add_warning`` for propagation semantics.
        """
        self.ext.setdefault("errors", []).append({"message": message, "from": self.name})
        self._dump_if_persisted()
        return self

    def add_note(self, message: str) -> "Result":
        """
        Add a note message to this result only.

        See ``add_warning`` for propagation semantics.
        """
        self.ext.setdefault("notes", []).append({"message": message, "from": self.name})
        self._dump_if_persisted()
        return self

    def set_link(self, link) -> "Result":
        self.links.append(link)
        self._dump_if_persisted()
        return self

    def _add_job_summary_to_info(self):
        if not self.info:
            total = 0
            fail_cnt = 0
            for r in self.results:
                if not r.is_ok():
                    fail_cnt += 1
                total += 1
            self.set_info(f"Failures: {fail_cnt}/{total}")

        return self

    @classmethod
    def file_name_static(cls, name):
        return f"{Settings.TEMP_DIR}/result_{Utils.normalize_string(name)}.json"

    def dump_atomically(self):
        """Like `dump`, but publishes by rename, so a reader never sees a truncated file.

        `dump` truncates in place, and a job killed mid-write would leave an unparseable
        result file for the runner. With a rename the previous content stands instead.
        """
        path = Path(self.file_name())
        tmp_path = path.with_name(f"{path.name}.{os.getpid()}.tmp")
        with open(tmp_path, "w", encoding="utf8") as f:
            json.dump(self.to_dict(self), f, indent=4)
        os.replace(tmp_path, path)
        return self

    def to_markdown(self, max_rows: int = 50, report_url: str = "") -> str:
        """Render this Result as a Markdown document suitable for posting
        as a GitHub check run's ``output.text``.

        Meant to be called on a job's top-level Result (the file dumped by
        ``runner.py`` at the end of a job). The top-level status goes into
        the header; ``self.results`` (sub-steps or individual tests) are
        counted by status and then rendered as a single table with
        failures sorted first. Plain text — no emoji.
        """
        from collections import Counter

        def _escape(s):
            return str(s).replace("|", r"\|").replace("\n", " ")

        def _fmt_duration(d):
            return f"{int(d)}s" if d else "—"

        def _info_cell(s):
            s = _escape(s or "")
            if len(s) <= 120:
                return s
            return f"[see report]({report_url})" if report_url else "see report"

        lines = []
        # GitHub already renders status + duration as the check summary
        # header, so don't repeat it in the body.
        if self.info:
            lines.append(_escape(self.info))
            lines.append("")

        refs = []
        for url in self.links or []:
            from urllib.parse import urlsplit

            path = urlsplit(url).path
            label = path.rsplit("/", 1)[-1] if path else ""
            refs.append(f"- [{label or url}]({url})")
        for f in self.files or []:
            refs.append(f"- `{Path(str(f)).name}`")
        if refs:
            lines.append("**Artifacts:**")
            lines.extend(refs)
            lines.append("")

        if self.results:
            counts = Counter(r.status for r in self.results)
            summary = ", ".join(f"{n} {s}" for s, n in counts.most_common())
            lines.append(f"**Sub-results ({len(self.results)}):** {summary}")
            lines.append("")

            # Failures first (FAIL > ERROR > other non-OK > OK/SKIPPED),
            # then by name. Truncated to max_rows.
            def sort_key(r):
                order = {
                    Result.Status.FAIL: 0,
                    Result.Status.ERROR: 1,
                    Result.Status.XPASS: 2,
                    Result.Status.UNKNOWN: 3,
                    Result.Status.XFAIL: 4,
                    Result.Status.OK: 5,
                    Result.Status.SKIPPED: 6,
                }
                return (order.get(r.status, 9), str(r.name))

            rows = sorted(self.results, key=sort_key)
            overflow = max(0, len(rows) - max_rows)
            rows = rows[:max_rows]

            lines.append("| Name | Status | Duration | Info |")
            lines.append("|---|---|---|---|")
            for r in rows:
                lines.append(
                    f"| `{_escape(r.name)}` | {r.status} | "
                    f"{_fmt_duration(r.duration)} | {_info_cell(r.info)} |"
                )
            if overflow:
                lines.append("")
                lines.append(f"_… {overflow} more rows omitted_")

        return "\n".join(lines)

    @classmethod
    def from_dict(cls, obj: Dict[str, Any]) -> "Result":
        sub_results = []
        for result_dict in obj.get("results", []):
            sub_res = cls.from_dict(result_dict)
            sub_results.append(sub_res)
        obj["results"] = sub_results
        # Ignore unknown keys to avoid NBC on field removal
        known_fields = {f.name for f in dataclasses.fields(cls)}
        obj = {k: v for k, v in obj.items() if k in known_fields}
        return Result(**obj)

    def update_duration(self):
        if self.duration:
            return self
        if self.start_time:
            self.duration = datetime.datetime.now().timestamp() - self.start_time
        else:
            print(f"NOTE: start_time is not set for job [{self.name}] Result - do not update duration")
        return self

    def set_timing(self, stopwatch: Utils.Stopwatch):
        self.start_time = stopwatch.start_time
        self.duration = stopwatch.duration
        return self

    @staticmethod
    def _label_name(entry):
        """Return the name of a label entry (handles legacy string entries)."""
        return entry if isinstance(entry, str) else entry.get("name")

    _UNSET = object()

    def set_label(self, label, link=_UNSET, hint=_UNSET):
        """Add or update a label.

        Each label is stored as a dict {"name": str, "link"?: str, "hint"?: str}.
        - link: optional URL — clicking the label opens it in a new tab.
        - hint: optional tooltip text shown on hover. If omitted on a new label,
          falls back to Result.LABEL_HINTS[label] when registered. On an existing
          label, omitting link/hint preserves the current value.
        """
        assert isinstance(label, str), f"label must be a string, got {type(label).__name__}"

        labels = self.ext.setdefault("labels", [])
        for i, existing in enumerate(labels):
            if self._label_name(existing) == label:
                merged = {"name": label}
                if isinstance(existing, dict):
                    for k in ("link", "hint"):
                        if k in existing:
                            merged[k] = existing[k]
                else:
                    # Legacy string entry — backfill default hint when migrating to dict.
                    default = self.LABEL_HINTS.get(label)
                    if default:
                        merged["hint"] = default
                if link is not self._UNSET:
                    if link:
                        merged["link"] = link
                    else:
                        merged.pop("link", None)
                if hint is not self._UNSET:
                    if hint:
                        merged["hint"] = hint
                    else:
                        merged.pop("hint", None)
                labels[i] = merged
                return self

        entry = {"name": label}
        if link is not self._UNSET and link:
            entry["link"] = link
        resolved_hint = hint if hint is not self._UNSET else self.LABEL_HINTS.get(label)
        if resolved_hint:
            entry["hint"] = resolved_hint
        labels.append(entry)
        return self

    def remove_label(self, label):
        if not self.ext.get("labels", None):
            return self
        self.ext["labels"] = [
            item for item in self.ext["labels"] if self._label_name(item) != label
        ]
        return self

    def get_labels(self):
        """Return list of label names."""
        return [self._label_name(item) for item in self.ext.get("labels", [])]

    def has_label(self, label):
        if label in self.get_labels():
            return True
        # Legacy fallback for results stored before the label/hlabel unification.
        return label in [x[0] for x in self.ext.get("hlabels", []) if x]

    def get_label_link(self, label):
        for item in self.ext.get("labels", []):
            if isinstance(item, dict) and item.get("name") == label:
                return item.get("link")
        # Legacy fallback for results stored before the label/hlabel unification.
        for h in self.ext.get("hlabels", []):
            if isinstance(h, (list, tuple)) and len(h) >= 2 and h[0] == label:
                return h[1]
        return None

    def get_label_hint(self, label):
        for item in self.ext.get("labels", []):
            if isinstance(item, dict) and item.get("name") == label:
                return item.get("hint")
        return None

    def set_comment(self, comment):
        self.ext["comment"] = comment

    @classmethod
    def from_pytest_run(
        cls,
        command,
        cwd=None,
        name="Tests",
        env=None,
        pytest_command="pytest",
        pytest_report_file=None,
        pytest_logfile=None,
        logfile=None,
        timeout=None,
    ):
        """
        Runs a pytest command, captures results in jsonl format, and creates a Result object.

        Args:
            command (str): The pytest command to run (without 'pytest' itself)
            cwd (str, optional): Working directory to run the command in
            name (str, optional): Name for the root Result object
            env (dict, optional): Environment variables for the pytest command
            pytest_command (str, optional): Command used to invoke pytest
            pytest_report_file (str, optional): Path to write the pytest jsonl report
            logfile (str, optional): Path to write pytest output logs
            timeout (int, optional): Hard timeout in seconds to kill the pytest process

        Returns:
            Result: A Result object with test cases as sub-Results
        """
        sw = Utils.Stopwatch()
        files = []
        if not pytest_report_file:
            pytest_report_file = ResultTranslator.PYTEST_RESULT_FILE

        with ContextManager.cd(cwd):
            supports_report_log = "--report-log" in Shell.get_output(
                "pytest --help", verbose=False
            )

            # Construct the full pytest command with jsonl report when the
            # plugin is installed; otherwise fall back to plain pytest so local
            # `praktika run <job>` still works in dev envs that only have the
            # base `pytest` package.
            full_command = f"{pytest_command} {command}"
            if supports_report_log:
                full_command += f" --report-log={pytest_report_file}"
                files.append(pytest_report_file)
            if pytest_logfile:
                full_command += f" --log-file={pytest_logfile}"
                files.append(pytest_logfile)
            if logfile:
                files.append(logfile)

            # Apply environment
            for key, value in (env or {}).items():
                print(f"Setting environment variable {key} to {value}")
                os.environ[key] = value

            if name is None:
                name = f"pytest_{command}"

            # Run pytest
            exit_code = Shell.run(full_command, log_file=logfile, timeout=timeout)
            if supports_report_log:
                test_result = ResultTranslator.from_pytest_jsonl(
                    pytest_report_file=pytest_report_file
                )
            else:
                print(
                    "WARNING: pytest-reportlog is unavailable, falling back to plain pytest results"
                )
                info = ""
                if exit_code != 0:
                    if logfile and os.path.isfile(logfile):
                        with open(logfile, "r", encoding="utf-8", errors="ignore") as f:
                            info = "".join(f.readlines()[-300:]).strip()
                    if not info:
                        info = f"pytest exited with code [{exit_code}]"
                    info = (
                        "pytest-reportlog plugin is not installed; using plain pytest fallback.\n\n"
                        + info
                    )
                test_result = Result.create_from(
                    name="pytest",
                    status=(
                        Result.Status.OK
                        if exit_code == 0
                        else Result.Status.FAIL
                        if exit_code == 1
                        else Result.Status.ERROR
                    ),
                    info=info,
                )

        return Result.create_from(
            name=name,
            results=test_result.results,
            status=test_result.status,
            stopwatch=sw,
            info=test_result.info,
            files=files,
        )

    @classmethod
    def _filter_out_ok_results(cls, result_obj):
        if not result_obj.results:
            return result_obj

        filtered = []
        for r in result_obj.results:
            if not r.is_ok():
                filtered.append(cls._filter_out_ok_results(r))

        if len(filtered) == len(result_obj.results):
            return result_obj  # No filtering needed

        result_copy = copy.deepcopy(result_obj)
        result_copy.results = filtered
        return result_copy

    @classmethod
    def _flat_failed_leaves(cls, result_obj, path=None):
        """
        Recursively flattens the result tree, returning a list of all failed leaf Result objects.
        A leaf is a Result with no sub-results or with only ok sub-results.
        Also tracks the path to each result and adds it to result.ext['path'] as a list of names.
        """
        if path is None:
            path = [result_obj.name]
        else:
            path = path + [result_obj.name]

        # If this result is OK, skip it
        if result_obj.is_ok():
            return []

        # Otherwise, collect failed leaves from children
        leaves = []
        for r in result_obj.results:
            if r.is_ok():
                continue
            elif not r.results:
                # This is a leaf - add the path to its ext
                if not hasattr(r, "ext") or r.ext is None:
                    r.ext = {}
                r.ext["result_tree_path"] = path + [r.name]  # store hierarchical path to the leaf so that report can build a navigation link to it
                leaves.append(r)
            else:
                # Recursively process children with updated path
                leaves.extend(cls._flat_failed_leaves(r, path=path))
        return leaves

    def to_failed_results_with_flat_leaves(self):
        """
        Creates a minimal result tree containing only failed jobs with their failed leaf results flattened.
        Returns a two-level structure: top-level failed jobs -> flat list of their failed leaf results.
        """
        result = copy.deepcopy(self)
        failed_results = []
        for r in result.results:
            if not r.is_ok():
                r.results = self._flat_failed_leaves(r)
                failed_results.append(r)
        result.results = failed_results
        return result

    # ext keys dropped from a job's result when it is embedded as a sub-result of
    # the workflow result. Only the heavy decimated host `metrics` timeline is
    # dropped - it is not rendered at the workflow level and is only needed on the
    # job's own report, which is uploaded separately with the full ext. Everything
    # else (labels/hlabels badges, storage_usage link sizes, warnings/errors/notes,
    # run_url) is lightweight and kept, so the workflow report and the embedded-node
    # fallback path in json.html keep rendering the same content.
    _WORKFLOW_SUB_RESULT_DROP_EXT_KEYS = ("metrics",)

    def update_sub_result(self, result: "Result", drop_nested_results=False):
        assert self.results, "BUG?"
        for i, result_ in enumerate(self.results):
            if result_.name == result.name:
                if result_.is_skipped() and result.is_dropped():
                    # job was skipped in workflow configuration by a user' hook
                    print(f"NOTE: Job [{result.name}] has completed status [{result_.status}] - do not switch status to [{result.status}]")
                    continue
                if drop_nested_results:
                    self.results[i] = copy.deepcopy(result)
                    self.results[i].results = self._flat_failed_leaves(result, path=[self.name])
                    self.results[i].ext = {
                        k: v
                        for k, v in (self.results[i].ext or {}).items()
                        if k not in self._WORKFLOW_SUB_RESULT_DROP_EXT_KEYS
                    }
                else:
                    self.results[i] = result
        self._update_status()
        return self

    def extend_sub_results(self, results: List["Result"]):
        assert isinstance(results, list) and len(results) > 0, "BUG?"
        self.results += results
        self._update_status()
        return self

    def _update_status(self):
        was_pending = False
        was_running = False
        if self.status == self.Status.PENDING:
            was_pending = True
        if self.status == self.Status.RUNNING:
            was_running = True

        has_pending, has_running, has_failed = False, False, False
        for result_ in self.results:
            if result_.status in (self.Status.RUNNING,):
                has_running = True
            if result_.status in (self.Status.PENDING,):
                has_pending = True
            if result_.status in (
                self.Status.ERROR,
                self.Status.DROPPED,
                self.Status.FAIL,
                self.Status.UNKNOWN,
                self.Status.XPASS,
            ):
                has_failed = True
        if has_running:
            self.status = self.Status.RUNNING
        elif has_pending:
            self.status = self.Status.PENDING
        elif has_failed:
            self.status = self.Status.FAIL
        else:
            self.status = self.Status.OK
        if (was_pending or was_running) and self.status not in (
            self.Status.PENDING,
            self.Status.RUNNING,
        ):
            print("Pipeline finished")
            self.update_duration()

    def add_ext_key_value(self, key, value):
        self.ext[key] = value
        return self

    @classmethod
    def create_new(cls, name, status, links=None, info="", results=None):
        return Result(
            name=name,
            status=status,
            start_time=None,
            duration=None,
            results=results or [],
            files=[],
            links=links or [],
            info=info,
        )

    @classmethod
    def from_gtest_run(
        cls,
        unit_tests_path,
        name="",
        with_log=False,
        command_launcher="",
        gtest_filter="",
    ):
        """
        Runs gtest and generates praktika Result from results
        :param unit_tests_path: path to gtest binary
        :param name: Should be set if executed as a job subtask with name @name.
        If it's a job itself job.name will be taken as name by default
        :param with_log: whether to log gtest output into separate file
        :param command_prefix: prefix to add to gtest command
        :param gtest_filter: gtest filter expression (passed as --gtest_filter)
        :return: Result
        """

        if not name:
            name = Info().job_name

        command = f"{unit_tests_path} --gtest_output='json:{ResultTranslator.GTEST_RESULT_FILE}'"
        if gtest_filter:
            command += f" --gtest_filter='{gtest_filter}'"
        if command_launcher:
            command = f"{command_launcher} {command}"

        Shell.check(f"rm {ResultTranslator.GTEST_RESULT_FILE}")
        result = Result.from_commands_run(
            name=name,
            command=[
                f"chmod +x {unit_tests_path}",
                command,
            ],
            with_log=True,
        )
        binary_failed = not result.is_ok()
        status, results, info = ResultTranslator.from_gtest()
        result.set_status(status).set_results(results).set_info(info)
        if binary_failed and result.is_ok():
            # gtest cases all passed but binary run exited non-zero — e.g. sanitizer
            # assertion triggered after the test body returned. This is a test failure,
            # not an infrastructure error.
            result.set_info("gtest binary run has non-zero exit code - see logs")
            result.set_status(Result.Status.FAIL)
        if result.is_error():
            # gtest.json is missing — the binary was killed before it could write results
            # (e.g. by a sanitizer or OOM). Note: gdb returns 0 even when the inferior
            # exits with a non-zero code, so we can't rely on binary_failed here.
            # Extract the sanitizer SUMMARY line from the log file if available.
            sanitizer_info = ""
            if result.files:
                log_content = Shell.get_output(f"cat {result.files[0]}", verbose=False)
                for line in log_content.splitlines():
                    if line.startswith("SUMMARY:"):
                        sanitizer_info = line
                        break
            result.info = sanitizer_info or info
            result.set_status(Result.Status.FAIL)
        return result

    @classmethod
    def from_junit_run(
        cls,
        command,
        report_glob=None,
        name="",
        with_log=True,
        workdir=None,
        env=None,
    ):
        """Runs a test command that emits JUnit XML and builds a Result whose
        sub-results are the individual test cases.

        Unlike gtest/pytest, the many JUnit producers (Ginkgo, go-junit-report,
        surefire, ...) each take their own report flag, so the caller passes the
        full `command` (str or list) already wired to write XML, plus a
        `report_glob` that matches the file(s) it produces. `report_glob`
        defaults to ResultTranslator.JUNIT_RESULT_FILE.

        Status reconciliation mirrors from_gtest_run:
        - no report / no cases parsed (process killed before writing, OOM, glob
          miss) -> ERROR.
        - cases parsed -> status derived from the cases.
        - all cases green but the process exited non-zero (panic or teardown
          failure after the specs finished) -> force FAIL; a green suite must
          not mask it.

        :param command: shell command (str) or list of commands to run.
        :param report_glob: recursive glob matching the JUnit XML report(s).
        :param name: Result name; defaults to the praktika job name.
        :param with_log: capture command output to a log file attached to the Result.
        :param workdir: optional working directory for the command.
        :param env: optional environment dict for the command.
        :return: Result
        """
        if not name:
            name = Info().job_name

        if not report_glob:
            report_glob = str(ResultTranslator.JUNIT_RESULT_FILE)
        # The command runs inside workdir, but from_commands_run restores cwd
        # before we parse, so a relative glob would miss files the command wrote
        # under workdir — anchor it to workdir now.
        if workdir and not os.path.isabs(report_glob):
            report_glob = os.path.join(workdir, report_glob)

        # Clear reports left by a prior invocation so a command that fails to
        # (re)write XML can't have stale cases parsed as this run's output
        # (mirrors from_gtest_run's rm of its report file).
        for stale in glob.glob(report_glob, recursive=True):
            try:
                os.remove(stale)
            except OSError:
                pass

        # fail_fast (default) so a failing command's non-zero exit is reflected in
        # the status: with a command list, from_commands_run otherwise reports only
        # the LAST command's result, which would let a failing test followed by a
        # passing cleanup produce a green result.
        result = Result.from_commands_run(
            name=name,
            command=command if isinstance(command, list) else [command],
            with_log=with_log,
            workdir=workdir,
            env=env,
        )
        process_failed = not result.is_ok()

        status, results, info, files = ResultTranslator.from_junit(report_glob)
        if files:
            result.set_files(files)

        if not results:
            # report missing or empty — the process likely died before writing
            result.set_status(Result.Status.ERROR)
            result.set_info(info or "JUnit report contained no test cases")
            return result

        result.set_results(results).set_status(status)
        if info:
            result.set_info(info)
        if process_failed and result.is_ok():
            result.set_status(Result.Status.FAIL)
            result.set_info(
                "test process exited with non-zero code despite all parsed cases passing - see logs"
            )
        return result

    @classmethod
    def from_junit_report(
        cls,
        report_glob=None,
        name="",
        stopwatch=None,
        process_exit_code=0,
        files=None,
        info="",
    ):
        """Build a Result from already-written JUnit XML report(s), reconciled
        with the exit code of a test process the caller ran itself.

        This is the "assemble only" half of from_junit_run: use it when the job
        must run the test command on its own — e.g. to wrap it in environment
        setup and collect failure diagnostics around it — rather than delegating
        the run to from_junit_run. Sub-results are the individual test cases, so
        the report page renders a per-spec table.

        Because the caller runs the process, it also owns timing: pass the
        job-level `stopwatch` (covering setup + the test run) and the process's
        `process_exit_code`; `files` are attached alongside the parsed reports.

        Status reconciliation mirrors from_junit_run:
        - no report / no cases parsed (process killed before writing, OOM, glob
          miss) -> ERROR.
        - cases parsed -> status derived from the cases.
        - all cases green but process_exit_code != 0 (panic or teardown failure
          after the specs finished) -> force FAIL; a green suite must not mask
          it.

        :param report_glob: recursive glob matching the JUnit XML report(s);
            defaults to ResultTranslator.JUNIT_RESULT_FILE.
        :param name: Result name; defaults to the praktika job name.
        :param stopwatch: Utils.Stopwatch measuring the job's wall time.
        :param process_exit_code: exit code of the test process the caller ran.
        :param files: extra files to attach (e.g. diagnostics archives).
        :param info: extra info note; a parse error takes precedence.
        :return: Result
        """
        if not name:
            name = Info().job_name

        base_files = list(files or [])
        status, results, parse_error, paths = ResultTranslator.from_junit(report_glob)
        if not results:
            return cls.create_from(
                name=name,
                status=cls.Status.ERROR,
                stopwatch=stopwatch,
                info=parse_error or info or "JUnit report contained no test cases",
                files=base_files + paths,
            )

        result = cls.create_from(
            name=name,
            results=results,
            stopwatch=stopwatch,
            files=base_files + paths,
            info=parse_error or info,
        )
        # A partial parse failure (parse_error set with some cases parsed) makes
        # from_junit return ERROR; honor it so a dropped/malformed shard can't
        # report green off the cases that happened to parse (mirrors from_junit_run,
        # which applies the parsed-aggregate status). create_from otherwise derives
        # the status from the parsed cases alone and would go green.
        if parse_error:
            result.set_status(status)
        if process_exit_code != 0 and result.is_ok():
            result.set_status(cls.Status.FAIL)
            result.set_info(
                "test process exited with non-zero code despite all parsed cases passing - see logs"
            )
        return result

    @classmethod
    def from_commands_run(
        cls,
        name,
        command,
        with_log=False,
        with_info=False,
        with_info_on_failure=True,
        fail_fast=True,
        workdir=None,
        command_args=None,
        command_kwargs=None,
        retries=1,
        retry_errors: Union[List[str], str] = "",
        env=None,
        info_extractor: Optional[Callable[[str], Optional[str]]] = None,
    ):
        """
        Executes shell commands or Python callables, optionally logging output, and handles errors.

        :param name: The name of the check.
        :param command: A shell command (str) or Python callable, or list of them.
        :param workdir: Optional working directory.
        :param with_log: Whether to log output to a file.
        :param with_info: Whether to fill in Result.info from command output.
        :param with_info_on_failure: Whether to fill in Result.info from command output on failure only.
        :param fail_fast: Whether to stop execution if one command fails.
        :param command_args: Positional arguments for the callable command.
        :param command_kwargs: Keyword arguments for the callable command.
        :param retries: The number of times to retry the command if it fails.
        :param retry_errors: The errors to retry on. Support for shell command(s) only.
        :param env: Optional environment dict for shell commands (e.g. the job
            python env so PYTHONPATH carries the checkout root for `ci.*` imports).
        :param info_extractor: Optional callable that condenses the raw command output
            into Result.info. It receives the full captured output as a single string
            and returns the condensed text to store, or None to fall back to the
            generic head+tail truncation. Use a native extractor such as
            `Result.cpp_build_info_extractor`, or supply your own. The extractor is a
            plain function, so it can also be called standalone on any log string.
        :return: Result object with status and optional log file.
        """

        # Stopwatch to track execution time
        stop_watch_ = Utils.Stopwatch()
        command_args = command_args or []
        command_kwargs = command_kwargs or {}

        # Set log file path if logging is enabled. Fall back to JOB_NAME so the log file
        # gets a real basename when `name=""` (otherwise it ends up as just ".log").
        if with_log or with_info or with_info_on_failure:
            log_name = name or _Environment.get().JOB_NAME
            log_file = f"{Utils.absolute_path(Settings.TEMP_DIR)}/{Utils.normalize_string(log_name)}.log"
        else:
            log_file = None

        # Ensure the command is a list for consistent iteration
        if not isinstance(command, list):
            fail_fast = False
            command = [command]

        print(f"> Start execution for [{name}]")
        res = True  # Track success/failure status
        info_lines = []
        # Caught-exception header + traceback, kept apart from the command output
        # so condensing/truncation can always preserve it: the traceback is the
        # actual cause of the failure and must not be buried under (or dropped in
        # favor of) the captured stdout.
        exception_lines = []
        with ContextManager.cd(workdir):
            for command_ in command:
                if callable(command_):
                    assert retries == 1, "FIXME: retry not supported for python callables"
                    # If command is a Python function, call it with provided arguments
                    if with_info or with_info_on_failure:
                        buffer = io.StringIO()
                    else:
                        buffer = "stdout"
                    try:
                        with Utils.Tee(stdout=buffer):
                            result = command_(*command_args, **command_kwargs)
                    except Exception as e:
                        result = False
                        tb = traceback.format_exc()
                        # Print the exception to real stdout (i.e. the job log):
                        # it is caught outside the Tee, so it is not in the
                        # captured buffer, and it would otherwise be visible only
                        # in the (truncated) Result.info.
                        print(
                            f"Command [{command_}] failed with exception [{e}]:\n{tb}"
                        )
                        exception_lines.extend(
                            [
                                f"Command [{command_}] failed with exception [{e}]:",
                                *tb.splitlines(),
                            ]
                        )
                    res = result if isinstance(result, bool) else not bool(result)
                    if (with_info_on_failure and not res) or with_info:
                        output = buffer.getvalue() if isinstance(result, bool) else str(result)
                        info_lines.extend(output.splitlines())
                        # Write callable output to log file for consistency with shell commands
                        if log_file and output:
                            with open(log_file, "a") as f:
                                f.write(output if output.endswith("\n") else output + "\n")
                else:
                    # Run shell command in a specified directory with logging and verbosity
                    exit_code = Shell.run(
                        command_,
                        verbose=True,
                        log_file=log_file,
                        retries=retries,
                        retry_errors=retry_errors,
                        env=env,
                    )
                    if with_info or (with_info_on_failure and exit_code != 0):
                        log_output = Shell.get_output(f"cat {log_file}")
                        info_lines += log_output.splitlines()
                    res = exit_code == 0

                # If fail_fast is enabled, stop on first failure
                if not res and fail_fast:
                    print(f"Execution stopped due to failure in [{command_}]")
                    break

        # Condense the collected command output into Result.info. A caller-supplied
        # info_extractor (e.g. the native Result.cpp_build_info_extractor) gets first
        # chance to pull out the meaningful part; when it is absent or declines
        # (returns None), fall back to the generic, format-agnostic head+tail trim.
        output = "\n".join(info_lines)
        extracted = info_extractor(output) if info_extractor is not None else None
        if extracted is not None:
            # The extractor surfaced the meaningful part inline, so the raw log
            # attaches only when the caller asks for it with with_log.
            info_lines = extracted.splitlines()
            truncated = False
        else:
            info_lines, truncated = Result._truncate_info_head_tail(info_lines)

        # A caught exception's traceback is the actual cause of the failure, so keep
        # it at the head unconditionally, ahead of the (possibly condensed) command
        # output. The traceback itself is never truncated: it is short relative to the
        # captured stdout it would otherwise be buried under (or dropped in favor of).
        if exception_lines:
            info_lines = exception_lines + info_lines

        # Create and return the result object with status and log file (if any)
        return Result.create_from(
            name=name,
            status=res,
            stopwatch=stop_watch_,
            info=info_lines,
            files=([log_file] if (with_log or truncated) and log_file else None),
        )

    # Budget for the generic, format-agnostic fallback used when no info_extractor
    # handles the output: keep the first HEAD and last TAIL lines so that the error,
    # whether printed first or summarized last, survives. The full log is attached.
    INFO_HEAD_LINES = 20
    INFO_TAIL_LINES = 100

    @staticmethod
    def _truncate_info_head_tail(info_lines: List[str]):
        """
        Generic fallback trimming for command/job output with no dedicated extractor.
        Keeps the first INFO_HEAD_LINES and last INFO_TAIL_LINES lines with a marker in
        between. Returns (lines, truncated).
        """
        budget = Result.INFO_HEAD_LINES + Result.INFO_TAIL_LINES
        if len(info_lines) <= budget:
            return info_lines, False
        omitted = len(info_lines) - budget
        trimmed = (
            info_lines[: Result.INFO_HEAD_LINES]
            + [f"~~~~~ truncated {omitted} lines ~~~~~"]
            + info_lines[-Result.INFO_TAIL_LINES :]
        )
        return trimmed, True

    # --- Native info extractors (text -> condensed info text, or None to defer) ---

    # Optional leading timestamp token, e.g. "[2026-10-16 13:20:17] ", that the job
    # log (Settings.RUN_LOG) prefixes to every line but the raw per-command log does not.
    _LINE_TS_RE = re.compile(r"^\[\d{4}-\d{2}-\d{2}[^\]]*\]\s?")
    # A ninja progress line, "[123/4567] Building ...", after stripping the timestamp.
    _NINJA_PROGRESS_RE = re.compile(r"^\[\d+/\d+\]")
    # A clang/gcc diagnostic, "path:line:col: error:" or "... fatal error:".
    _CC_DIAG_RE = re.compile(r":\d+:\d+:\s+(?:fatal\s+)?error:")
    # Linker diagnostics that carry no file:line:col prefix.
    _LINK_ERR_RE = re.compile(
        r"(?:\bld(?:\.lld|\.gold|\.bfd)?\b.*\berror:|undefined (?:symbol|reference)|duplicate symbol)"
    )

    @staticmethod
    def cpp_build_info_extractor(output: str) -> Optional[str]:
        """
        Native info_extractor for ninja/clang/gcc C/C++ builds.

        Anchors on ninja's authoritative ``FAILED:`` markers - the line ninja prints
        immediately before a failed edge's output - and keeps each failed block (the
        compiler diagnostics) while dropping the huge compiler command line. If there is
        no ``FAILED:`` marker (e.g. a clang-tidy run), it falls back to the clang/gcc
        ``error:``/``fatal error:`` diagnostics and linker errors with a little context.

        Tolerant of an optional leading ``[timestamp]`` prefix, so it works both on the
        raw per-command build log and on the whole job log (Settings.RUN_LOG).

        Returns the condensed text, or None when it recognizes nothing (so the caller
        falls back to the generic head+tail trim).
        """
        MAX_BLOCKS = 5
        MAX_CMD_LINE_LEN = 1000
        MAX_INFO_LINES = 300

        lines = output.splitlines()

        def content(line: str) -> str:
            return Result._LINE_TS_RE.sub("", line)

        def is_block_boundary(line: str) -> bool:
            c = content(line)
            return (
                c.startswith("FAILED:")
                or c.startswith("ninja:")
                or bool(Result._NINJA_PROGRESS_RE.match(c))
            )

        selected: List[str] = []

        # 1) ninja FAILED: blocks - the reliable anchor for a ninja build.
        blocks: List[List[str]] = []
        i = 0
        n = len(lines)
        while i < n and len(blocks) < MAX_BLOCKS:
            if content(lines[i]).startswith("FAILED:"):
                block = [lines[i]]
                j = i + 1
                while j < n and not is_block_boundary(lines[j]):
                    if len(lines[j]) > MAX_CMD_LINE_LEN:
                        block.append("<... compiler command line omitted ...>")
                    else:
                        block.append(lines[j])
                    j += 1
                blocks.append(block)
                i = j
            else:
                i += 1

        if blocks:
            total_failed = sum(1 for line in lines if content(line).startswith("FAILED:"))
            header = f"Found {total_failed} failed build step(s)"
            if total_failed > len(blocks):
                header += f"; showing first {len(blocks)}"
            selected.append(header + ":")
            for block in blocks:
                selected.append("")
                selected.extend(block)
        else:
            # 2) No FAILED: marker - fall back to clang/gcc diagnostics and linker errors.
            diag_idx = [
                k
                for k, line in enumerate(lines)
                if Result._CC_DIAG_RE.search(content(line)) or Result._LINK_ERR_RE.search(content(line))
            ]
            if not diag_idx:
                return None
            start = max(0, diag_idx[0] - 5)
            end = min(n, diag_idx[-1] + 6)
            selected.append(f"Found {len(diag_idx)} compiler/linker error line(s):")
            selected.extend(lines[start:end])

        # Always surface ninja's final verdict if present.
        stopped = [line for line in lines if content(line).startswith("ninja: build stopped")]
        if stopped:
            selected.append("")
            selected.append(stopped[-1])

        # Cap the extractor's own output; the first failures matter most, so keep the head.
        if len(selected) > MAX_INFO_LINES:
            omitted = len(selected) - MAX_INFO_LINES
            selected = selected[:MAX_INFO_LINES] + [f"~~~~~ truncated {omitted} lines ~~~~~"]

        return "\n".join(selected)

    def do_not_block_pipeline_on_failure(self):
        return self.ext.get("do_not_block_pipeline_on_failure", False)

    def do_not_cache(self):
        return self.ext.get("do_not_cache", False)

    def is_completed_by_job(self):
        """Whether `complete_job` published this result: setters can persist a status earlier."""
        return self.ext.get("completed_by_job", False)

    def complete_job(
        self,
        with_job_summary_in_info=True,
        do_not_block_pipeline_on_failure=False,
        disable_attached_files_sorting=False,
        do_not_cache=False,
        skip_ai_assist=False,
    ):
        if with_job_summary_in_info:
            self._add_job_summary_to_info()
        if do_not_block_pipeline_on_failure and not self.is_ok():
            self.ext["do_not_block_pipeline_on_failure"] = True
        # A job sets this when its failure is not something the orchestrator AI
        # advisor should investigate (e.g. a deliberate draft-PR gate): the
        # advisor skips it as a trigger and omits it from the failure context.
        if skip_ai_assist:
            self.ext["skip_ai_assist"] = True
        # A job sets this flag when its verdict depends on run-time state no digest input
        # captures, so a later commit with the same digest must not reuse its success record.
        if do_not_cache:
            self.ext["do_not_cache"] = True
        self.ext["completed_by_job"] = True
        if not disable_attached_files_sorting:
            try:
                # Normalize to string and sort by filename case-insensitively
                self.files.sort(key=lambda f: Path(str(f)).name.lower())
            except Exception as e:
                print(f"WARNING: Failed to sort attached files: {e}")
        # The job may be killed by its timeout during this final publish, and the
        # result file may already hold the rows checkpointed by the job itself.
        self.dump_atomically()
        print(self.to_stdout_formatted())
        if not self.is_ok():
            sys.exit(1)
        else:
            sys.exit(0)

    def get_info_truncated(
        self,
        max_info_lines_cnt=100,
        truncate_from_top=True,
        max_line_length=0,
    ):
        """
        Get truncated info string with line count and line length limits applied.

        Args:
            max_info_lines_cnt: Maximum number of info lines to include
            truncate_from_top: If True, truncate from the top; if False, truncate from the bottom
            max_line_length: Maximum length of each line (0 means no limit)

        Returns:
            Truncated info string
        """
        info_lines = self.info.splitlines()

        # Truncate info lines if too many
        if len(info_lines) > max_info_lines_cnt:
            truncated_count = len(info_lines) - max_info_lines_cnt
            if truncate_from_top:
                info_lines = [f"~~~~~ truncated {truncated_count} lines ~~~~~"] + info_lines[-max_info_lines_cnt:]
            else:
                info_lines = info_lines[:max_info_lines_cnt] + [f"~~~~~ truncated {truncated_count} lines ~~~~~"]

        # Truncate individual lines if too long
        if max_line_length > 0:
            info_lines = [line[:max_line_length] + "..." if len(line) > max_line_length else line for line in info_lines]

        return "\n".join(info_lines)

    def to_stdout_formatted(
        self,
        indent="",
        output="",
        max_info_lines_cnt=100,
        truncate_from_top=True,
        max_line_length=0,
    ):
        """
        Format the result and its sub-results as a human-readable string for stdout output.

        Args:
            indent: Current indentation level (used for nested results)
            output: Accumulated output string (used for recursive calls)
            max_info_lines_cnt: Maximum number of info lines to display
            truncate_from_top: If True, truncate from the top; if False, truncate from the bottom
            max_line_length: Maximum length of each line (0 means no limit)

        Returns:
            Formatted string representation of the result
        """
        add_frame = not output
        sub_indent = indent + "  "

        # Check if colors should be used: local run + TTY + terminal supports colors
        use_colors = Info().is_local_run and sys.stdout.isatty() and os.environ.get("TERM", "").lower() != "dumb"

        # Define color variables once to avoid repetition
        status_color = ""
        frame_color = ""
        reset_color = ""

        if use_colors:
            reset_color = _Colors.RESET
            if self.is_success():
                status_color = _Colors.GREEN + _Colors.BOLD
                frame_color = _Colors.GREEN
            elif self.is_failure() or self.is_error():
                status_color = _Colors.RED + _Colors.BOLD
                frame_color = _Colors.RED
            else:
                status_color = _Colors.YELLOW + _Colors.BOLD
                frame_color = _Colors.YELLOW

        if add_frame:
            output = f"{indent}{frame_color}{'+' * 80}{reset_color}\n"

        if add_frame or not self.is_ok():
            # Capitalize status and only show name if it's not empty
            status_text = str(self.status).capitalize()
            name_text = f" [{self.name}]" if self.name else ""
            output += f"{indent}{status_color}{status_text}{reset_color}{name_text}\n"
            truncated_info = self.get_info_truncated(
                max_info_lines_cnt=max_info_lines_cnt,
                truncate_from_top=truncate_from_top,
                max_line_length=max_line_length,
            )
            for line in truncated_info.splitlines():
                output += f"{sub_indent}| {line}\n"

        # Recursively format sub-results if this result is not ok
        if not self.is_ok():
            for sub_result in self.results:
                output = sub_result.to_stdout_formatted(
                    indent=sub_indent,
                    output=output,
                    max_info_lines_cnt=max_info_lines_cnt,
                    truncate_from_top=truncate_from_top,
                    max_line_length=max_line_length,
                )

        if add_frame:
            output += f"{indent}{frame_color}{'+' * 80}{reset_color}\n"

        return output

    def get_sub_result_by_name(self, name, recursive=False) -> Optional["Result"]:
        if not name:
            return self
        for r in self.results:
            if r.name == name:
                return r
        if recursive:
            for r in self.results:
                res = r.get_sub_result_by_name(name, recursive=True)
                if res:
                    return res
        return None

    def sort(self, sub_result_name="", failed_first=True):
        if not self.results:
            return self
        sub_result_to_sort = self.get_sub_result_by_name(sub_result_name)
        if failed_first and sub_result_to_sort:
            # Stable partition: move all not-ok results to beginning, preserve order within groups
            not_ok_results = [r for r in sub_result_to_sort.results if not r.is_ok()]
            ok_results = [r for r in sub_result_to_sort.results if r.is_ok()]
            sub_result_to_sort.results = not_ok_results + ok_results
        else:
            raise RuntimeError("Not implemented")
        return self

    def to_event(self, info: "Info"):
        result_dict = Result.to_dict(self)

        def _prune_result_for_feed(result):
            """Strip result down to fields used by the Slack feed.

            The feed only needs ``name`` and ``status`` from each sub-result,
            plus ``report_url`` from the top-level ``ext``.  Everything else
            (links, storage_usage, files, assets, nested results, …) is dead
            weight that bloats the per-user JSON on S3.
            """
            if not isinstance(result, dict):
                return

            for key in ("info", "start_time", "duration", "files", "assets", "links"):
                result.pop(key, None)

            results = result.get("results")
            if isinstance(results, list):
                result["results"] = [{"name": r.get("name", ""), "status": r.get("status", "")} for r in results if isinstance(r, dict)]

            # Keep only report_url from ext
            ext = result.get("ext")
            if isinstance(ext, dict):
                report_url = ext.get("report_url", "")
                result["ext"] = {"report_url": report_url} if report_url else {}

        _prune_result_for_feed(result_dict)

        return Event(
            type=Event.Type.COMPLETED if self.is_completed() else Event.Type.RUNNING,
            timestamp=int(time.time()),
            sha=info.sha,
            ci_status=self.status,
            result=result_dict,
            ext={
                "pr_number": info.pr_number,
                "pr_title": info.pr_title,
                "branch": info.git_branch,
                "commit_message": info.commit_message,
                "linked_pr_number": info.linked_pr_number or 0,
                "parent_pr_number": info.get_kv_data("parent_pr_number") or 0,
                "repo_name": info.repo_name,
                "report_url": info.get_job_report_url(latest=False),
                "change_url": info.change_url,
                "workflow_name": info.workflow_name,
                "base_branch": info.base_branch,
                "run_id": info.run_id,
                "run_url": info.run_url,
                "commit_authors": info.commit_authors,
                "is_cancelled": self.ext.get("is_cancelled", False),
            },
        )


class ResultInfo:
    SETUP_ENV_JOB_FAILED = "Failed to set up job env, it is praktika bug or misconfiguration"
    PRE_JOB_FAILED = "Failed to do a job pre-run step, it is praktika bug or misconfiguration"
    KILLED = "Job killed or terminated, no Result provided"
    NOT_FOUND_IMPOSSIBLE = "No Result file (bug, or job misbehaviour, must not ever happen)"
    DROPPED_DUE_TO_PREVIOUS_FAILURE = "Dropped due to previous failure"
    TIMEOUT = "Timeout"

    GH_STATUS_ERROR = "Failed to set GH commit status"
    OPEN_ISSUES_CHECK_ERROR = "Failed to check open issues"

    NOT_FINALIZED = "Job failed to produce Result due to a script error or CI runner issue"
    JOB_DID_NOT_FINISH = "Job did not finish, GitHub reported"

    S3_ERROR = "S3 call failure"


class _ResultS3:
    # Map the ``kind`` field used in ``_Environment.REPORT_MESSAGES`` to the
    # ``ext`` bucket rendered by ``praktika.html``. Unknown kinds fall into notes.
    _REPORT_MESSAGE_KIND_TO_EXT_KEY = {
        "warning": "warnings",
        "error": "errors",
        "note": "notes",
    }

    @classmethod
    def append_report_messages(cls, result, messages):
        """
        Append ``{"message", "kind", "from"}`` dicts from
        ``_Environment.REPORT_MESSAGES`` into ``result.ext`` under the
        matching ``warnings``/``errors``/``notes`` bucket.
        """
        for msg in messages:
            key = cls._REPORT_MESSAGE_KIND_TO_EXT_KEY.get(msg.get("kind"), "notes")
            result.ext.setdefault(key, []).append({"message": msg["message"], "from": msg["from"]})

    @classmethod
    def copy_result_to_s3(cls, result, clean=False):
        result.dump()
        env = _Environment.get()
        result_file_path = result.file_name()
        s3_path = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}/{Path(result_file_path).name}"
        if clean:
            S3.delete(s3_path)
        # gzip is supported by most browsers
        archive_file = Utils.compress_gz(result_file_path)
        if archive_file:
            assert archive_file.endswith(".gz")
            content_encoding = "gzip"
        else:
            content_encoding = ""
            archive_file = result_file_path

        url = S3.copy_file_to_s3(
            s3_path=s3_path,
            local_path=archive_file,
            text=True,
            content_encoding=content_encoding,
            with_rename=True,
        )
        return url

    @classmethod
    def copy_result_from_s3(cls, local_path):
        env = _Environment.get()
        file_name = Path(local_path).name
        s3_path = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}/{file_name}"
        S3.copy_file_from_s3(s3_path=s3_path, local_path=local_path)

    @classmethod
    def copy_result_from_s3_with_version(cls, local_path):
        env = _Environment.get()
        file_name = Path(local_path).name
        s3_path = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}"
        s3_file = f"{s3_path}/{file_name}"

        return S3.copy_file_from_s3_with_version(s3_path=s3_file, local_path=local_path)

    @classmethod
    def copy_result_to_s3_with_version(cls, result, version, no_strict=False):
        result.dump()
        filename = Path(result.file_name()).name
        env = _Environment.get()
        s3_path = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}/"
        s3_file = f"{s3_path}{filename}"

        return S3.copy_file_to_s3_with_version(
            s3_path=s3_file,
            local_path=result.file_name(),
            version=version,
            text=True,
            no_strict=no_strict,
        )

    @classmethod
    def upload_result_files_to_s3(cls, result: Result, s3_subprefix="", _uploaded_file_link=None):
        parts = [
            s3_subprefix.strip("/"),
            Utils.normalize_string(result.name).strip("/"),
        ]
        s3_subprefix = "/".join([p for p in parts if p])
        if not _uploaded_file_link:
            _uploaded_file_link = {}

        # Deduplicate files by normalizing paths to absolute strings
        unique_files = {}
        for file in result.files:
            # Convert to Path and resolve to absolute path
            file_path = Path(file).resolve()
            file_str = str(file_path)
            if file_str not in unique_files:
                unique_files[file_str] = file  # Keep original file reference

        for file_str, file in unique_files.items():
            try:
                if not Path(file).is_file():
                    print(f"ERROR: Invalid file [{file}] in [{result.name}] - skip upload")
                    result.set_info(f"WARNING: File [{file}] was not found")
                    file_link = S3._upload_file_to_s3(file, upload_to_s3=False)
                elif file in _uploaded_file_link:
                    # in case different sub results have the same file for upload
                    file_link = _uploaded_file_link[file]
                else:
                    is_text = False
                    for text_file_suffix in Settings.TEXT_CONTENT_EXTENSIONS:
                        if file.endswith(text_file_suffix):
                            print(f"File [{file}] matches Settings.TEXT_CONTENT_EXTENSIONS [{Settings.TEXT_CONTENT_EXTENSIONS}] - add text attribute for s3 object")
                            is_text = True
                            break
                    file_link = S3._upload_file_to_s3(
                        file,
                        upload_to_s3=True,
                        text=is_text,
                        s3_subprefix=s3_subprefix,
                    )
                    _uploaded_file_link[file] = file_link

                result.links.append(file_link)
            except Exception as e:
                traceback.print_exc()
                print(f"ERROR: Failed to upload file [{file}] for result [{result.name}]")
                result.set_info(f"ERROR: Failed to upload file [{file}]: {e}")
        result.files = []

        # Upload assets in parallel (preserving relative paths for HTML interlinking)
        assets = result.ext.get("assets") or []
        if assets:
            asset_paths = [
                Path(a).resolve() for a in assets if Path(a).is_file()
            ]
            if asset_paths:
                common_root = os.path.commonpath([p.parent for p in asset_paths])
                env = _Environment.get()
                base_s3_prefix = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}/{s3_subprefix}".replace("//", "/")

                print(f"INFO: Uploading {len(asset_paths)} assets to {base_s3_prefix} in parallel")
                with ThreadPoolExecutor(max_workers=50) as executor:
                    futures = {
                        executor.submit(
                            S3.upload_asset_streaming,
                            asset,
                            f"{base_s3_prefix}/{asset.relative_to(common_root)}",
                        ): asset
                        for asset in asset_paths
                    }
                for future, asset in futures.items():
                    try:
                        future.result()
                    except Exception as e:
                        print(f"ERROR: Failed to upload asset [{asset}]: {e}")
        result.ext.pop("assets", None)

        if result.results:
            for result_ in result.results:
                cls.upload_result_files_to_s3(
                    result_,
                    s3_subprefix=s3_subprefix,
                    _uploaded_file_link=_uploaded_file_link,
                )
        return result

    @classmethod
    def update_workflow_results(
        cls,
        workflow_name,
        new_sub_results=None,
        storage_usage=None,
        compute_usage=None,
        pipeline_utilization=None,
        report_messages=None,
        clear_report_sources=None,
        replace_usage=False,
        top_links=None,
        top_ext=None,
    ):
        # ``replace_usage=True`` SETS the usage aggregates instead of merging
        # (accumulating) them. The native orchestrator recomputes the full
        # storage/compute/pipeline aggregate from all job Results and re-asserts
        # it every loop, so it must overwrite — not add — or the totals would
        # multiply. The per-job runner path keeps replace_usage=False (each job
        # contributes its slice once). See orchestrator/REPORT_OWNERSHIP.md.
        assert new_sub_results or top_links or top_ext

        attempt = 1
        prev_status = ""
        new_status = ""
        MAX_ATTEMPTS = 50

        while attempt < MAX_ATTEMPTS:
            version = cls.copy_result_from_s3_with_version(Result.file_name_static(workflow_name))
            workflow_result = Result.from_fs(workflow_name)
            prev_status = workflow_result.status
            changed, change_log = cls._apply_workflow_update(
                workflow_result,
                new_sub_results=new_sub_results,
                storage_usage=storage_usage,
                compute_usage=compute_usage,
                pipeline_utilization=pipeline_utilization,
                report_messages=report_messages,
                clear_report_sources=clear_report_sources,
                replace_usage=replace_usage,
                top_links=top_links,
                top_ext=top_ext,
            )
            new_status = workflow_result.status
            if not changed:
                print("Workflow report unchanged - skip upload")
                return None
            print(change_log)
            if cls.copy_result_to_s3_with_version(
                workflow_result,
                version=version + 1,
                no_strict=attempt < MAX_ATTEMPTS - 1,
            ):
                break
            print(f"Attempt [{attempt}] to upload workflow result failed")
            attempt += 1
            # random delay (0-2s) to reduce contention and minimize race conditions
            # when multiple concurrent jobs attempt to update the workflow report
            time.sleep(random.uniform(0, 2))

        if prev_status != new_status:
            print(f"Workflow status changed: [{prev_status}] -> [{new_status}]")
            return new_status
        else:
            print(f"Workflow status unchanged: [{new_status}]")
            return None

    @classmethod
    def _apply_workflow_update(
        cls,
        workflow_result,
        new_sub_results=None,
        storage_usage=None,
        compute_usage=None,
        pipeline_utilization=None,
        report_messages=None,
        clear_report_sources=None,
        replace_usage=False,
        top_links=None,
        top_ext=None,
    ):
        """Apply a workflow-report update to an in-memory ``workflow_result`` and
        report whether it changed. Mutates ``workflow_result`` in place.

        Returns ``(changed: bool, change_log: str)`` where ``change_log`` is a
        ready-to-print description of the rows that drove the change (empty string
        when nothing changed). Shared by the download+CAS path
        (``update_workflow_results``) and the orchestrator single-writer path
        (``update_workflow_results_inmem``) so both apply updates identically.
        """
        # Snapshot the report as read so we can (a) skip the version-bumping
        # upload when applying our update is a no-op, and (b) log exactly which
        # rows changed. The orchestrator's publish_report re-asserts every loop
        # (a few seconds apart for the whole run), so without this an idle run
        # accumulates hundreds of identical report versions.
        before_full = json.dumps(Result.to_dict(workflow_result), sort_keys=True)
        before_rows = {
            r.name: json.dumps(Result.to_dict(r), sort_keys=True)
            for r in (workflow_result.results or [])
        }
        before_status = {r.name: r.status for r in (workflow_result.results or [])}
        if new_sub_results:
            if isinstance(new_sub_results, Result):
                new_sub_results = [new_sub_results]
            for result_ in new_sub_results:
                workflow_result.update_sub_result(result_, drop_nested_results=True).dump()
        # replace_usage=True overwrites (orchestrator recomputes the full
        # aggregate each loop); otherwise merge/accumulate (per-job runner
        # contributions). Merge double-counts on a rerun — acceptable for the
        # per-job path; the orchestrator path avoids it by recomputing+setting.
        if storage_usage:
            workflow_result.ext["storage_usage"] = (
                storage_usage
                if replace_usage
                else StorageUsage.from_dict(workflow_result.ext.get("storage_usage", {})).merge_with(storage_usage)
            )

        if compute_usage:
            workflow_result.ext["compute_usage"] = (
                compute_usage
                if replace_usage
                else ComputeUsage.from_dict(workflow_result.ext.get("compute_usage", {})).merge_with(compute_usage)
            )

        if pipeline_utilization:
            workflow_result.ext["pipeline_utilization"] = (
                pipeline_utilization
                if replace_usage
                else PipelineUtilization.from_dict(workflow_result.ext.get("pipeline_utilization", {})).merge_with(pipeline_utilization)
            )

        if clear_report_sources:
            for key in cls._REPORT_MESSAGE_KIND_TO_EXT_KEY.values():
                if key in workflow_result.ext:
                    workflow_result.ext[key] = [e for e in workflow_result.ext[key] if e.get("from") not in clear_report_sources]

        if report_messages:
            cls.append_report_messages(workflow_result, report_messages)

        if top_links:
            for _lnk in top_links:
                if _lnk and _lnk not in workflow_result.links:
                    workflow_result.links.append(_lnk)

        if top_ext:
            workflow_result.ext.update(top_ext)

        # Applying our update changed nothing — skip the version-bumping upload so
        # we don't burn a report version on identical content. This is the common
        # case for the orchestrator's per-loop re-assert once the DAG is steady.
        after_full = json.dumps(Result.to_dict(workflow_result), sort_keys=True)
        if after_full == before_full:
            return False, ""

        # Log which rows drove this upload (status transition where it applies)
        # so the log stream shows *what* changed, not just a version bump.
        after_rows = {
            r.name: json.dumps(Result.to_dict(r), sort_keys=True)
            for r in (workflow_result.results or [])
        }
        after_status = {r.name: r.status for r in (workflow_result.results or [])}
        changed = []
        for name, blob in after_rows.items():
            if before_rows.get(name) == blob:
                continue
            old = before_status.get(name)
            new = after_status.get(name)
            if name not in before_rows:
                changed.append(f"{name} [new:{new}]")
            elif old != new:
                changed.append(f"{name} [{old}->{new}]")
            else:
                changed.append(f"{name} [{new}]")
        removed = [n for n in before_rows if n not in after_rows]
        if not changed and not removed:
            # Only ext/links/usage differed (no per-row change).
            changed = ["<workflow metadata>"]
        change_desc = ", ".join(changed[:20])
        if len(changed) > 20:
            change_desc += f", (+{len(changed) - 20} more)"
        if removed:
            change_desc += f"; removed: {', '.join(removed[:20])}"
        return True, f"Workflow report changed ({len(changed)}): {change_desc}"

    @classmethod
    def overwrite_result_to_s3(cls, result):
        """Plain overwrite of a result at its canonical key — no gzip, no version
        metadata, no optimistic-concurrency check.

        Safe ONLY for a sole writer: the native-path orchestrator owns the
        workflow summary (runner pre_run/post_run and _finish_workflow no longer
        write it), so there is no concurrent writer to guard against and the
        versioned read-modify-write is unnecessary. Matches the versioned path's
        plain-text encoding (text=True, no ContentEncoding) so the report frontend
        and any reader are unaffected.
        """
        result.dump()
        env = _Environment.get()
        s3_path = f"{Settings.S3_REPORT_BUCKET}/{env.get_s3_prefix()}/{Path(result.file_name()).name}"
        return S3.copy_file_to_s3(
            s3_path=s3_path, local_path=result.file_name(), text=True, with_rename=True
        )

    @classmethod
    def update_workflow_results_inmem(
        cls,
        workflow_result,
        dirty=False,
        new_sub_results=None,
        storage_usage=None,
        compute_usage=None,
        pipeline_utilization=None,
        report_messages=None,
        clear_report_sources=None,
        replace_usage=False,
        top_links=None,
        top_ext=None,
    ):
        """Single-writer (orchestrator) update path — no download, no versioning.

        On the native path (ORCHESTRATOR_OWNS_REPORT) the orchestrator holds the
        authoritative workflow summary in memory and is its SOLE writer, so there
        is no concurrent writer to guard against: apply the update to the in-memory
        ``workflow_result`` and PLAIN-OVERWRITE the summary object (same key) only
        when the content changed. No per-loop download, and no version /
        optimistic-concurrency CAS — that is only needed on the GitHub-Actions path
        where concurrent per-job writers still race the summary (see
        ``update_workflow_results``). ``workflow_result`` is mutated in place.

        ``dirty`` carries forward a *previously failed* overwrite: ``_apply`` has
        already mutated the in-memory summary, so a later loop's diff would read
        "unchanged" and never repair S3 — the ``dirty`` flag forces a retry until
        the overwrite lands. Returns the new dirty state (True = overwrite failed
        this loop, retry next time). Never raises — report upkeep must not crash
        the run.
        """
        changed, change_log = cls._apply_workflow_update(
            workflow_result,
            new_sub_results=new_sub_results,
            storage_usage=storage_usage,
            compute_usage=compute_usage,
            pipeline_utilization=pipeline_utilization,
            report_messages=report_messages,
            clear_report_sources=clear_report_sources,
            replace_usage=replace_usage,
            top_links=top_links,
            top_ext=top_ext,
        )
        if not changed and not dirty:
            # No per-loop log here: this runs every poll (~WAIT_POLL_INTERVAL_S)
            # and is almost always a no-op, so it would flood the run log. The
            # poll cadence is logged once at DAG-drive start instead.
            return False
        print(change_log if changed else "Workflow report retrying previous failed upload")
        try:
            if cls.overwrite_result_to_s3(workflow_result):
                return False
            print("  [warn] workflow summary overwrite failed; will retry next publish")
        except Exception as e:
            print(f"  [warn] workflow summary overwrite raised: {type(e).__name__}: {e}; will retry")
        return True


class ResultTranslator:
    GTEST_RESULT_FILE = Path("./ci/tmp/gtest.json").absolute()
    PYTEST_RESULT_FILE = Path("./ci/tmp/pytest.jsonl").absolute()
    JUNIT_RESULT_FILE = Path("./ci/tmp/junit.xml").absolute()

    # JUnit child tag -> praktika status. A <testcase> carries at most one of
    # these; its absence means the case passed.
    _JUNIT_TAG_STATUS = (
        ("failure", Result.Status.FAIL),
        ("error", Result.Status.ERROR),
        ("skipped", Result.Status.SKIPPED),
    )

    @classmethod
    def _junit_case_status(cls, testcase):
        for tag, status in cls._JUNIT_TAG_STATUS:
            if testcase.find(tag) is not None:
                return status
        return Result.Status.OK

    @classmethod
    def _junit_case_info(cls, testcase):
        """Failure/error/skip message + body, for Result.info."""
        for tag, _ in cls._JUNIT_TAG_STATUS:
            el = testcase.find(tag)
            if el is not None:
                msg = (el.get("message") or "").strip()
                body = (el.text or "").strip()
                return "\n".join(p for p in (msg, body) if p)
        return ""

    @staticmethod
    def _junit_case_duration(testcase):
        try:
            return float(testcase.get("time") or 0)
        except ValueError:
            return None

    @classmethod
    def _parse_junit_file(cls, path):
        """Parse one JUnit XML file into a list of per-testcase Results."""
        results = []
        root = ET.parse(path).getroot()
        # root may be <testsuites> (wrapping many) or a lone <testsuite>;
        # iter() yields the element itself too, so both shapes are covered.
        for suite in root.iter("testsuite"):
            suite_name = suite.get("name", "")
            for tc in suite.findall("testcase"):
                # Many emitters (Ginkgo, go-junit-report) put the spec text in
                # name and the suite/package in classname; join them for a
                # readable, stable row label.
                prefix = tc.get("classname", "") or suite_name
                name = tc.get("name", "")
                full = " :: ".join(p for p in (prefix, name) if p) or name or "(unnamed)"
                results.append(
                    Result(
                        name=full,
                        status=cls._junit_case_status(tc),
                        duration=cls._junit_case_duration(tc),
                        info=cls._junit_case_info(tc),
                    )
                )
        return results

    @classmethod
    def from_junit(cls, report_glob=None):
        """Parse JUnit XML report(s) into per-testcase Results.

        `report_glob` is a (recursive) glob pattern; suites that emit one file
        per run pass a concrete path, Ginkgo-style suites that shard across many
        files pass e.g. `./ci/tmp/**/junit*.xml`. Defaults to JUNIT_RESULT_FILE.

        Mirrors `from_gtest`: returns ``(status, results, info, files)`` where
        `files` are the JUnit reports actually matched (for attaching to the
        Result). A missing report / no test cases yields ERROR.
        """
        if not report_glob:
            report_glob = str(cls.JUNIT_RESULT_FILE)

        paths = sorted(glob.glob(str(report_glob), recursive=True))
        if not paths:
            info = f"No JUnit report matched [{report_glob}]"
            print(f"ERROR: {info}")
            return Result.Status.ERROR, [], info, []

        results = []  # type: List[Result]
        parse_error = ""
        for p in paths:
            try:
                results.extend(cls._parse_junit_file(p))
            except Exception as e:  # malformed / truncated XML
                parse_error = f"Failed to parse JUnit report [{p}]: {e}"
                print(f"ERROR: {parse_error}")
                break

        if not results:
            info = parse_error or "JUnit report contained no test cases"
            return Result.Status.ERROR, [], info, paths

        status = Result.Status.OK
        for r in results:
            if r.status == Result.Status.ERROR:
                status = Result.Status.ERROR
                break
            if r.status == Result.Status.FAIL:
                status = Result.Status.FAIL
        # A partial parse failure (some files parsed, one broke) must NOT report
        # green off the cases that did parse: an entire shard was dropped, so the
        # aggregate is ERROR. Parsed cases are still returned for the report.
        if parse_error:
            status = Result.Status.ERROR
        return status, results, parse_error, paths

    @staticmethod
    def _render_chain(chain):
        """Render a serialized pytest longrepr "chain": every exception, oldest first."""
        out = ""
        for pair in chain:
            if not isinstance(pair, list):
                continue
            # a rendered traceback already ends with its own message, so the
            # per-entry reprcrash would only repeat it
            has_rt = len(pair) >= 1 and isinstance(pair[0], dict) and "reprentries" in pair[0]
            if has_rt:
                for re_entry in pair[0].get("reprentries", []):
                    dd = re_entry.get("data", {})
                    if not isinstance(dd, dict):
                        continue
                    # a frame with no source location serializes the key as
                    # present-and-null, so a get() default never fires
                    fileloc = dd.get("reprfileloc")
                    if not isinstance(fileloc, dict):
                        fileloc = {}
                    fpath = fileloc.get("path")
                    flineno = fileloc.get("lineno")
                    fmsg = fileloc.get("message")
                    header_parts = []
                    if fpath is not None and flineno is not None:
                        header_parts.append(f"File: {fpath}:{flineno}")
                    if fmsg:
                        header_parts.append(str(fmsg))
                    if header_parts:
                        if out:
                            out += "\n"
                        out += " - ".join(header_parts)
                    if dd.get("lines"):
                        if out:
                            out += "\n"
                        out += "\n".join(dd["lines"])
            elif len(pair) >= 2 and isinstance(pair[1], dict):
                crash = pair[1]
                p = crash.get("path")
                ln = crash.get("lineno")
                msg = crash.get("message")
                seg = []
                if p is not None and ln is not None:
                    seg.append(f"File: {p}:{ln}")
                if msg:
                    seg.append(str(msg))
                if seg:
                    if out:
                        out += "\n"
                    out += "\n".join(seg)
            # pytest attaches the causal separator to the entry it follows
            if len(pair) >= 3 and pair[2]:
                if out:
                    out += "\n"
                out += str(pair[2])
        return out

    @staticmethod
    def _chain_of(longrepr):
        """The chain, only when it is authoritative: reprtraceback is just its last entry."""
        if not isinstance(longrepr, dict):
            return None
        chain = longrepr.get("chain")
        return chain if isinstance(chain, list) and len(chain) > 1 else None

    @classmethod
    def from_gtest(cls):
        """The json is described by the next proto3 scheme:
        (It's wrong, but that's a copy/paste from
        https://google.github.io/googletest/advanced.html#generating-a-json-report)

        syntax = "proto3";

        package googletest;

        import "google/protobuf/timestamp.proto";
        import "google/protobuf/duration.proto";

        message UnitTest {
          int32 tests = 1;
          int32 failures = 2;
          int32 disabled = 3;
          int32 errors = 4;
          google.protobuf.Timestamp timestamp = 5;
          google.protobuf.Duration time = 6;
          string name = 7;
          repeated TestCase testsuites = 8;
        }

        message TestCase {
          string name = 1;
          int32 tests = 2;
          int32 failures = 3;
          int32 disabled = 4;
          int32 errors = 5;
          google.protobuf.Duration time = 6;
          repeated TestInfo testsuite = 7;
        }

        message TestInfo {
          string name = 1;
          string file = 6;
          int32 line = 7;
          enum Status {
            RUN = 0;
            NOTRUN = 1;
          }
          Status status = 2;
          google.protobuf.Duration time = 3;
          string classname = 4;
          message Failure {
            string failures = 1;
            string type = 2;
          }
          repeated Failure failures = 5;
        }"""

        test_results = []  # type: List[Result]

        if not Path(cls.GTEST_RESULT_FILE).exists():
            print(f"ERROR: No test result file [{cls.GTEST_RESULT_FILE}]")
            return (
                Result.Status.ERROR,
                test_results,
                f"No test result file [{cls.GTEST_RESULT_FILE}]",
            )

        try:
            with open(cls.GTEST_RESULT_FILE, "r", encoding="utf-8", errors="ignore") as j:
                report = json.load(j)
        except Exception as e:
            print(f"ERROR: failed to read json [{e}]")
            return (
                Result.Status.ERROR,
                [
                    Result(
                        name="Parsing Error",
                        status=Result.Status.ERROR,
                        files=[cls.GTEST_RESULT_FILE],
                        info=str(e),
                    )
                ],
                "ERROR: failed to read gtest json",
            )

        total_counter = report["tests"]
        failed_counter = report["failures"]
        error_counter = report["errors"]

        description = ""
        SEGFAULT = "Segmentation fault. "
        SIGNAL = "Exit on signal. "
        for suite in report["testsuites"]:
            suite_name = suite["name"]
            for test_case in suite["testsuite"]:
                case_name = test_case["name"]
                test_time = float(test_case["time"][:-1])
                raw_logs = None
                if "failures" in test_case:
                    raw_logs = ""
                    for failure in test_case["failures"]:
                        raw_logs += failure["failure"]
                    if (
                        "Segmentation fault" in raw_logs  # type: ignore
                        and SEGFAULT not in description
                    ):
                        description += SEGFAULT
                    if (
                        "received signal SIG" in raw_logs  # type: ignore
                        and SIGNAL not in description
                    ):
                        description += SIGNAL
                if test_case["status"] == "NOTRUN":
                    test_status = Result.Status.SKIPPED
                elif raw_logs is None:
                    test_status = Result.Status.OK
                else:
                    test_status = Result.Status.FAIL

                test_results.append(
                    Result(
                        f"{suite_name}.{case_name}",
                        test_status,
                        duration=test_time,
                        info=raw_logs,
                    )
                )

        check_status = Result.Status.OK
        test_status = Result.Status.OK
        tests_time = float(report["time"][:-1])
        if failed_counter:
            check_status = Result.Status.FAIL
            test_status = Result.Status.FAIL
        if error_counter:
            check_status = Result.Status.ERROR
            test_status = Result.Status.ERROR
        test_results.append(Result(report["name"], test_status, duration=tests_time))

        if not description:
            description += f"fail: {failed_counter + error_counter}, passed: {total_counter - failed_counter - error_counter}"

        return (
            check_status,
            test_results,
            description,
        )

    @classmethod
    def from_pytest_jsonl(cls, pytest_report_file, enable_capture_output_to_info=False):
        """
        Parses a pytest jsonl report file and creates a hierarchical Result object.

        Args:
            pytest_report_file (str): Path to the pytest jsonl report file
            enable_capture_output_to_info (bool): Whether to capture test output in Result.info

        Returns:
            List[Result]: A list of Result objects representing individual test cases
        """
        name = "pytest"
        if not os.path.isfile(pytest_report_file):
            print(f"ERROR: Pytest report file {pytest_report_file} not found")
            return Result.create_from(
                name=name,
                status=Result.Status.ERROR,
                info=f"Pytest report file {pytest_report_file} not found",
            )

        # Track test cases by their node_id, and also track failures by phase
        test_results = {}
        test_failures = {}  # To track failures in each phase (setup/call/teardown)
        session_exitstatus = None  # Track overall session exit status

        try:
            with open(pytest_report_file, "r") as f:
                for line in f:
                    try:
                        entry = json.loads(line.strip())

                        # Process SessionFinish to check exitstatus
                        if entry.get("$report_type") == "SessionFinish":
                            session_exitstatus = entry.get("exitstatus")
                            continue

                        # NEW: Handle collection-time reports (import errors, syntax errors, etc.)
                        if entry.get("$report_type") == "CollectReport":
                            node_id = entry.get("nodeid") or ""
                            outcome = entry.get("outcome")
                            # Only surface failed collection items to avoid noise
                            if outcome in ("failed", "error"):
                                # Build info from longrepr and optional sections
                                info_parts = []
                                longrepr = entry.get("longrepr")
                                if isinstance(longrepr, str) and longrepr:
                                    info_parts.append(longrepr)
                                elif isinstance(longrepr, dict) and longrepr:
                                    # Best-effort: mirror traceback builder from TestReport for dict shape
                                    try:
                                        lr_txt = ""
                                        _chain = cls._chain_of(longrepr)
                                        if _chain is not None:
                                            lr_txt = cls._render_chain(_chain)
                                        crash = longrepr.get("reprcrash") if _chain is None else None
                                        if isinstance(crash, dict):
                                            p = crash.get("path")
                                            ln = crash.get("lineno")
                                            msg = crash.get("message")
                                            seg = []
                                            if p is not None and ln is not None:
                                                seg.append(f"File: {p}:{ln}")
                                            if msg:
                                                seg.append(str(msg))
                                            if seg:
                                                lr_txt += "\n".join(seg)
                                        rt = longrepr.get("reprtraceback") if _chain is None else None
                                        if isinstance(rt, dict) and "reprentries" in rt:
                                            composed = []
                                            for re_entry in rt.get("reprentries", []):
                                                dd = re_entry.get("data", {})
                                                # a frame with no source location serializes the key
                                                # as present-and-null, so a get() default never fires
                                                fileloc = dd.get("reprfileloc") if isinstance(dd, dict) else None
                                                if not isinstance(fileloc, dict):
                                                    fileloc = {}
                                                fpath = fileloc.get("path")
                                                flineno = fileloc.get("lineno")
                                                fmsg = fileloc.get("message")
                                                header_parts = []
                                                if fpath is not None and flineno is not None:
                                                    header_parts.append(f"File: {fpath}:{flineno}")
                                                if fmsg:
                                                    header_parts.append(str(fmsg))
                                                if header_parts:
                                                    composed.append(" - ".join(header_parts))
                                                if isinstance(dd, dict) and dd.get("lines"):
                                                    composed.extend(dd["lines"])
                                            if composed:
                                                if lr_txt:
                                                    lr_txt += "\n"
                                                lr_txt += "\n".join(composed)
                                        if lr_txt:
                                            info_parts.append(lr_txt)
                                    except Exception:
                                        pass
                                if enable_capture_output_to_info:
                                    # Sections (captured output) if any
                                    sections = entry.get("sections", [])
                                    try:
                                        sec_chunks = []
                                        for sec in sections:
                                            if isinstance(sec, list) and len(sec) == 2:
                                                title, content = sec
                                                if content:
                                                    sec_chunks.append(f"===== {title} =====\n{content}")
                                        if sec_chunks:
                                            info_parts.append("\n".join(sec_chunks))
                                    except Exception:
                                        pass

                                # Create a result for the module/node that failed to collect
                                test_results[node_id or "<collection>"] = Result(
                                    name=node_id or "<collection>",
                                    status=Result.Status.ERROR,
                                    duration=None,
                                    info="\n".join([p for p in info_parts if p]),
                                )
                            # Skip successful collection entries
                            continue

                        # Process based on event type
                        if entry.get("$report_type") in ("TestReport",):
                            node_id = entry.get("nodeid")
                            outcome = entry.get("outcome")
                            duration = entry.get("duration")
                            when = entry.get("when", "")

                            # Build a human-readable traceback string from longrepr
                            traceback_str = ""
                            if "longrepr" in entry:
                                data = entry["longrepr"]
                                # reprcrash: include file:line and message if present
                                if data and isinstance(data, dict) and "reprcrash" in data:
                                    crash = data.get("reprcrash", {})
                                    path = crash.get("path")
                                    lineno = crash.get("lineno")
                                    message = crash.get("message")
                                    parts = []
                                    has_rt = isinstance(data.get("reprtraceback"), dict)
                                    if not has_rt:
                                        if path is not None and lineno is not None:
                                            parts.append(f"File: {path}:{lineno}")
                                        if message:
                                            parts.append(str(message))
                                        if parts:
                                            traceback_str += "\n".join(parts)
                                # A chained failure carries every exception in "chain" (oldest
                                # first), while "reprtraceback" is only its last entry, so the
                                # chain is authoritative whenever it holds more than one.
                                _use_chain = cls._chain_of(data) is not None
                                # reprtraceback: collect lines
                                if not _use_chain and data and isinstance(data, dict) and "reprtraceback" in data:
                                    rt = data.get("reprtraceback", {})
                                    if isinstance(rt, dict) and "reprentries" in rt:
                                        composed = []
                                        for re_entry in rt.get("reprentries", []):
                                            dd = re_entry.get("data", {})
                                            # include per-frame file location for full stack context
                                            fileloc = dd.get("reprfileloc") if isinstance(dd, dict) else None
                                            if not isinstance(fileloc, dict):
                                                fileloc = {}
                                            fpath = fileloc.get("path")
                                            flineno = fileloc.get("lineno")
                                            fmsg = fileloc.get("message")
                                            header_parts = []
                                            if fpath is not None and flineno is not None:
                                                header_parts.append(f"File: {fpath}:{flineno}")
                                            if fmsg:
                                                header_parts.append(str(fmsg))
                                            if header_parts:
                                                composed.append(" - ".join(header_parts))
                                            if isinstance(dd, dict) and dd.get("lines"):
                                                composed.extend(dd["lines"])
                                        if composed:
                                            if traceback_str:
                                                traceback_str += "\n"
                                            traceback_str += "\n".join(composed)
                                # chain: every exception of a chained failure, oldest first;
                                # also the fallback when there is no top-level reprtraceback
                                elif data and isinstance(data, dict) and "chain" in data:
                                    try:
                                        rendered = cls._render_chain(data.get("chain") or [])
                                        if rendered:
                                            if traceback_str:
                                                traceback_str += "\n"
                                            traceback_str += rendered
                                    except Exception:
                                        # Be resilient to unexpected shapes
                                        pass

                            # In pytest 8.x, xfail outcomes are not reported via the
                            # "outcome" field directly. Instead they appear as:
                            #   xfailed: outcome="skipped" + wasxfail field present
                            #   xpassed: outcome="passed"  + wasxfail field present
                            # Normalize those here so the mapping below handles both
                            # pytest 7.x ("xfailed"/"xpassed") and pytest 8.x.
                            if entry.get("wasxfail") is not None:
                                if outcome == "skipped":
                                    outcome = "xfailed"
                                elif outcome == "passed":
                                    outcome = "xpassed"

                            # Map pytest outcome to Result status
                            status = {
                                "passed": Result.Status.OK,
                                "failed": Result.Status.FAIL,
                                "skipped": Result.Status.SKIPPED,
                                "xfailed": Result.Status.XFAIL,  # expected failure: OK
                                "xpassed": Result.Status.XPASS,  # unexpected pass: fails job
                                "error": Result.Status.ERROR,
                            }.get(outcome, Result.Status.ERROR)

                            # Track failures by phase (XFAIL is not a failure)
                            if status in (
                                Result.Status.FAIL,
                                Result.Status.ERROR,
                                Result.Status.XPASS,
                            ):
                                if node_id not in test_failures:
                                    test_failures[node_id] = {}
                                test_failures[node_id][when] = status

                            # Include captured sections (stdout/stderr) for failures to help debugging
                            if outcome in ("failed", "error") and entry.get("sections") and enable_capture_output_to_info:
                                try:
                                    sec_chunks = []
                                    for sec in entry.get("sections", []):
                                        if isinstance(sec, list) and len(sec) == 2:
                                            title, content = sec
                                            if content:
                                                sec_chunks.append(f"===== {title} =====\n{content}")
                                    if sec_chunks:
                                        sec_text = "\n".join(sec_chunks)
                                        if traceback_str:
                                            traceback_str += "\n" + sec_text
                                        else:
                                            traceback_str = sec_text
                                except Exception:
                                    pass

                            # Create or update test result
                            if node_id not in test_results:
                                test_result = Result(
                                    name=node_id,
                                    status=status,
                                    duration=duration,
                                    info=traceback_str,
                                )
                                test_results[node_id] = test_result
                            else:
                                # accumulate duration setup + call + teardown
                                test_results[node_id].duration += duration

                                # Always override with a failure, or keep existing failure
                                _failure_statuses = (
                                    Result.Status.FAIL,
                                    Result.Status.XPASS,
                                )
                                if status in _failure_statuses or test_results[node_id].status in _failure_statuses:
                                    test_results[node_id].status = status
                                # Update info if we now have traceback
                                if traceback_str:
                                    if not test_results[node_id].info:
                                        test_results[node_id].info = traceback_str
                                    elif traceback_str not in test_results[node_id].info:
                                        test_results[node_id].info += f"\n[{when}]\n" + traceback_str
                                # Only update with non-failure if there's no existing failure
                                elif test_results[node_id].status not in (
                                    Result.Status.FAIL,
                                    Result.Status.ERROR,
                                    Result.Status.XPASS,
                                ):
                                    # For non-failures, prefer 'call' phase over others
                                    if when == "call":
                                        test_results[node_id].status = status

                    except json.JSONDecodeError as e:
                        print(f"Error decoding line in jsonl file: {e}")
                        traceback.print_exc()
                        continue

            # Make a final pass to ensure any test with failures in any phase is marked as failed
            for node_id, failures in test_failures.items():
                if failures:  # If there are any failures for this test
                    # Prioritize failures: setup > call > teardown
                    if "setup" in failures:
                        test_results[node_id].status = failures["setup"]
                    elif "call" in failures:
                        test_results[node_id].status = failures["call"]
                    elif "teardown" in failures:
                        test_results[node_id].status = failures["teardown"]

            R = Result.create_from(name=name, results=list(test_results.values()))

            if session_exitstatus == 0:
                # pytest exit code 0 means all tests passed or xfailed (from pytest's perspective).
                # We additionally treat XPASS as a failure, so FAIL is also valid here.
                assert R.status in (
                    Result.Status.OK,
                    Result.Status.FAIL,
                ), f"pytest session exit code 0 does not match autogenerated status [{R.status}]"
                return R

            if session_exitstatus == 1:
                if R.status == Result.Status.OK:
                    print(f"WARNING: Tests are all OK, but exit code is 1; timeout or other runner issue - reset overall status to [{Result.Status.ERROR}]")
                    R.status = Result.Status.ERROR
                return R

            R.status = Result.Status.ERROR
            if session_exitstatus == 2:
                R.info = "Test execution was interrupted"
            elif session_exitstatus == 3:
                R.info = "Internal error in pytest or a plugin"
            elif session_exitstatus == 4:
                R.info = "pytest command line usage error"
            elif session_exitstatus == 5:
                R.info = "No tests were collected"
            else:
                R.info = "Unknown error"

            R.info += f" (exit status: {session_exitstatus})"
            return R

        except Exception as e:
            print(f"Failed to parse pytest jsonl: {e}, {traceback.print_exc()}")
            traceback.print_exc()
            return Result.create_from(
                name=name,
                status=Result.Status.ERROR,
                info=f"Failed to parse pytest jsonl: {e}, {traceback.print_exc()}",
            )
