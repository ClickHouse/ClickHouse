"""Legacy CIDB result-export backend.

The ``legacy_cidb`` destination writes the **old** ``checks`` schema — GitHub-
Actions-era column names (``pull_request_number`` / ``check_*`` / ``test_*`` /
``test_context_raw``), legacy ``check_status`` strings (``success`` / ``failure``
/ …), and the ``attributes`` JSON column — for a repo that still owns that table
(e.g. clickhouse-private). It reuses the internal connection resolution and the
``CIDB`` HTTP transport; only the row schema differs from the refined
``result_export`` backends.

Enable it in a project by selecting the destination (it falls back to the
project's existing ``SECRET_CI_DB_CONNECTION`` / ``CI_DB_*`` settings)::

    from praktika.result_export import ResultExport, LEGACY_CIDB
    RESULT_EXPORT = [ResultExport(LEGACY_CIDB)]
"""

import copy
import dataclasses
import json
import urllib.parse
from typing import List, Optional

from ._environment import _Environment
from .info import Info
from .result import Result
from .utils import Utils
from .result_export import CIDBExporter, LEGACY_CIDB

# Result.Status -> legacy check_status string.
_STATUS_TO_CIDB = {
    Result.Status.OK: "success",
    Result.Status.FAIL: "failure",
    Result.Status.ERROR: "error",
    Result.Status.SKIPPED: "skipped",
    Result.Status.PENDING: "pending",
    Result.Status.RUNNING: "running",
    Result.Status.DROPPED: "dropped",
    Result.Status.UNKNOWN: "failure",
    Result.Status.XFAIL: "success",
    Result.Status.XPASS: "failure",
}

# Stats-link column map for the legacy `checks` table (see CIDB.get_link...).
_LEGACY_STATS_COLUMNS = {
    "started_at": "check_start_time",
    "pr_number": "pull_request_number",
    "job_name": "check_name",
    "raw_text": "test_context_raw",
}


def convert_status(status: str) -> str:
    """Map a Result.Status value to the legacy check_status string. An empty
    status (the synthetic workflow-usage row) passes through; an already-legacy
    string is idempotent."""
    if not status:
        return ""
    legacy = _STATUS_TO_CIDB.get(status)
    if legacy is not None:
        return legacy
    assert (
        status in _STATUS_TO_CIDB.values()
    ), f"Invalid status [{status}] for CIDB check_status"
    return status


@dataclasses.dataclass
class LegacyTableRecord:
    pull_request_number: int
    commit_sha: str
    workflow_name: str
    commit_url: str
    check_name: str
    check_status: str
    check_duration_ms: Optional[int]
    check_start_time: str
    report_url: str
    pull_request_url: str
    base_ref: str
    base_repo: str
    head_ref: str
    head_repo: str
    task_url: str
    instance_type: str
    instance_id: str
    test_name: str
    test_status: str
    test_duration_ms: Optional[int]
    test_context_raw: str
    attributes: dict = dataclasses.field(default_factory=dict)

    def __post_init__(self):
        self.check_status = convert_status(self.check_status)


def build_legacy_rows(result: Result, result_name_for_cidb: str) -> List[str]:
    """The old ``json_data_generator``: one legacy row for the job plus one per
    nested test case. Returns JSON strings ready for ``insert_rows``."""
    from .cidb import CIDB

    env = _Environment.get()
    # Host metrics plus the attempt this row came from, written only for re-runs.
    job_attributes = CIDB._host_usage_attributes(result.ext.get("metrics"))
    if env.RUN_ATTEMPT > 1:
        job_attributes["run_attempt"] = env.RUN_ATTEMPT

    base_record = LegacyTableRecord(
        pull_request_number=env.PR_NUMBER,
        commit_sha=env.SHA,
        workflow_name=env.WORKFLOW_NAME,
        commit_url=env.COMMIT_URL,
        check_name=result.name,
        check_status=result.status,
        check_duration_ms=int(result.duration * 1000) if result.duration else None,
        check_start_time=Utils.timestamp_to_str(result.start_time),
        report_url=Info().get_job_report_url(),
        pull_request_url=env.CHANGE_URL,
        base_ref=env.BASE_BRANCH,
        base_repo=env.REPOSITORY,
        head_ref=env.BRANCH,
        head_repo=env.FORK_NAME,
        task_url=Info().get_job_url(),
        instance_type=",".join(
            filter(None, [env.INSTANCE_TYPE, env.INSTANCE_LIFE_CYCLE])
        ),
        instance_id=env.INSTANCE_ID,
        test_name="",
        test_status="",
        test_duration_ms=None,
        test_context_raw=result.info,
        attributes=job_attributes,
    )
    rows = [json.dumps(dataclasses.asdict(base_record))]

    test_cases = CIDB._get_sub_result_with_test_cases(result, result_name_for_cidb)
    if test_cases:
        for result_ in test_cases.results:
            record = copy.copy(base_record)
            record.attributes = {}  # host usage is job-level only
            record.test_name = result_.name
            record.report_url = (
                record.report_url
                + f"&name_1={urllib.parse.quote(result.name, safe='')}"
            )
            if result_.start_time:
                record.check_start_time = Utils.timestamp_to_str(result_.start_time)
            record.test_status = result_.status
            if result_.duration:
                record.test_duration_ms = int(result_.duration * 1000)
            record.test_context_raw = result_.info
            rows.append(json.dumps(dataclasses.asdict(record)))
    return rows


def build_legacy_usage_row(usage: dict) -> Optional[str]:
    """The old ``insert_workflow_usage`` record: a single legacy summary row, or
    ``None`` when there is nothing to write."""
    from .cidb import CIDB

    attributes = CIDB.build_usage_attributes(**usage)
    if not attributes:
        return None
    # Legacy rows carry the legacy status string in pipeline_status.
    if attributes.get("pipeline_status"):
        attributes["pipeline_status"] = convert_status(attributes["pipeline_status"])
    info = Info()
    record = LegacyTableRecord(
        pull_request_number=info.pr_number,
        commit_sha=info.sha,
        workflow_name=info.workflow_name,
        commit_url=info.commit_url,
        check_name=info.workflow_name,
        check_status="",
        check_duration_ms=0,
        check_start_time=Utils.timestamp_to_str(Utils.timestamp()),
        report_url=info.get_report_url(),
        pull_request_url=info.change_url,
        base_ref=info.base_branch,
        base_repo=info.repo_name,
        head_ref=info.git_branch,
        head_repo=info.fork_name,
        task_url="",
        instance_type=",".join(
            filter(None, [info.instance_type, info.instance_lifecycle])
        ),
        instance_id=info.instance_id,
        test_name="",
        test_status="",
        test_duration_ms=0,
        test_context_raw="",
        attributes=attributes,
    )
    return json.dumps(dataclasses.asdict(record))


class LegacyCIDBExporter(CIDBExporter):
    """Writes the legacy ``checks`` schema. Inherits connection resolution and
    the stats link from :class:`CIDBExporter`; only the rows differ."""

    destination = LEGACY_CIDB
    # Legacy writes the `checks` table; fall back to CI_DB_TABLE_NAME (not the
    # refined `praktika_checks` default of the base CIDBExporter).
    default_table = None

    def export_job_result(self, result: Result, result_name_for_cidb: str) -> None:
        rows = build_legacy_rows(result, result_name_for_cidb)
        self._client = self._connect()
        self._client.insert_rows(rows)

    def export_workflow_usage(self, usage: dict) -> None:
        row = build_legacy_usage_row(usage)
        if row is None:
            print(f"NOTE: no workflow usage data to insert into [{self.label}]")
            return
        self._connect().insert_rows([row])

    def get_stats_link(self, test_case_result: Result, job, env) -> str:
        if self._client is None:
            return ""
        from .settings import Settings

        return self._client.get_link_to_test_case_statistics(
            test_case_result.name,
            failure_patterns=Settings.TEST_FAILURE_PATTERNS,
            test_output=test_case_result.info,
            url=Settings.CI_DB_READ_URL,
            user=Settings.CI_DB_READ_USER,
            job_name=job.name,
            pr_base_branches=[env.BASE_BRANCH, Settings.MAIN_BRANCH],
            columns=_LEGACY_STATS_COLUMNS,
        )
