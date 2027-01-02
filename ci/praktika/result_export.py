"""Pluggable result-export destinations.

The runner (per-job rows) and the orchestrator (the single workflow-usage row)
no longer talk to ``praktika.cidb.CIDB`` directly — they build the configured
list of exporters and iterate them. Each exporter owns its transport,
connection and target; they all share one row schema (:class:`ResultRecord`),
so CI results fan out to several destinations at once, and a new backend is
just another entry in the registry — no change to the call sites.

A project declares destinations as a list of :class:`ResultExport` configs on
``Settings.RESULT_EXPORT`` — each config carries its own secret / database /
table (or bucket), so there is no single global "external CIDB" knob::

    from praktika.result_export import ResultExport, CIDB, EXTERNAL_CIDB, S3_PARQUET

    RESULT_EXPORT = [
        ResultExport(CIDB),                                 # internal CIDB
        ResultExport(EXTERNAL_CIDB, secret="praktika-ext-cidb",
                     database="default", table="praktika_checks"),
        ResultExport(S3_PARQUET, bucket="my-artifacts", prefix="ci-results"),
    ]

``None`` (the default) keeps a single internal CIDB, reusing
``SECRET_CI_DB_CONNECTION`` / ``CI_DB_*``. The whole thing is gated by the
per-workflow ``Workflow.Config.enable_cidb``.

Backends:

- ``cidb``          — the internal native CIDB (``CI_DB_*``), with the stats link.
- ``external_cidb`` — an external ClickHouse (e.g. Cloud), reached passwordless
  through the S3Proxy or direct with a runner-held secret.
- ``s3_parquet``    — the serverless data lake: immutable Parquet dropped on the
  artifact bucket with the instance role (see docs/proposals/native-analytics.md).

All three write the same :class:`ResultRecord` schema
(``docs/result-export.md``).
"""

# Deferred annotations + lazy heavy imports: this module is imported by
# ci/settings during early praktika package init (for the ResultExport config +
# destination constants), before praktika.Job/Workflow exist. The row builders
# and exporters import _Environment / Info / Result / Settings / Utils lazily
# inside their functions, so importing this module never triggers that cycle.
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import tempfile
import urllib.parse
from typing import TYPE_CHECKING, List, Optional, Tuple

if TYPE_CHECKING:
    # Type-only; the runtime imports are lazy inside functions (see note above).
    from .result import Result

# Destination string constants. Plain strings so a project's Settings can name a
# destination without importing this module.
CIDB = "cidb"
EXTERNAL_CIDB = "external_cidb"
S3_PARQUET = "s3_parquet"
# Legacy GitHub-Actions-era `checks` schema, for a repo that still owns that
# table (e.g. clickhouse-private). Implemented in result_export_legacy and
# resolved lazily (it imports from this module).
LEGACY_CIDB = "legacy_cidb"
_DESTINATIONS = (CIDB, EXTERNAL_CIDB, S3_PARQUET, LEGACY_CIDB)


@dataclasses.dataclass
class ResultExport:
    """One result-export destination's config (what a project puts in
    ``Settings.RESULT_EXPORT``). Owns the destination's connection/target so
    multiple destinations coexist without a shared global knob. See the module
    docstring for fields and the ``ResultExporter`` subclasses for behaviour."""

    destination: str
    secret: str = ""  # SSM param of the {url,user,password[,database,table]} blob
    database: str = ""  # CH database override
    table: str = ""  # target table (required for external_cidb)
    bucket: str = ""  # s3_parquet target bucket
    prefix: str = "ci-results"  # s3_parquet key prefix
    label: str = ""  # display label when several share a destination


def _as_result_export(item) -> Optional["ResultExport"]:
    """One config item → ResultExport. Accepts a ResultExport, a destination
    string, or a plain dict (projects use dicts so ``ci/settings`` stays
    import-free — the controller reads that file without praktika installed)."""
    if isinstance(item, ResultExport):
        return item
    if isinstance(item, str):
        return ResultExport(item)
    if isinstance(item, dict):
        return ResultExport(**item)
    return None


def normalize_result_export(value) -> List["ResultExport"]:
    """Accept ``None`` / a destination string / a :class:`ResultExport` / a dict
    / a list of those → a list of :class:`ResultExport`. ``None`` maps to ``[]``
    (the caller supplies the default)."""
    if value is None:
        return []
    single = _as_result_export(value)
    if single is not None:
        return [single]
    return [r for r in (_as_result_export(i) for i in value) if r is not None]


# --------------------------------------------------------------------------- #
# Row schema + builders (shared by every backend)
# --------------------------------------------------------------------------- #


@dataclasses.dataclass
class ResultRecord:
    """The one result-export row schema (``docs/result-export.md``).
    Praktika-native vocabulary (job/stage/test), native status strings,
    ``run_attempt`` promoted to a column, ``change_url`` merging pr/commit url,
    ``attributes`` last."""

    pr_number: int
    sha: str
    workflow_name: str
    run_attempt: int
    job_name: str
    stage_name: str
    test_name: str
    job_status: str
    test_status: str
    job_duration_ms: Optional[int]
    test_duration_ms: Optional[int]
    started_at: str
    failure_fingerprint: str
    raw_text: str
    report_url: str
    run_url: str
    change_url: str
    base_ref: str
    base_repo: str
    head_ref: str
    head_repo: str
    instance_type: str
    instance_id: str
    attributes: dict = dataclasses.field(default_factory=dict)


# ClickHouse column types for the chDB Parquet writer / the DDL, in ResultRecord
# field order. attributes is written as a JSON string (one flat object per row).
_PARQUET_SCHEMA = (
    "pr_number UInt32, sha String, workflow_name String, run_attempt UInt32, "
    "job_name String, stage_name String, test_name String, job_status String, "
    "test_status String, job_duration_ms Nullable(UInt64), "
    "test_duration_ms Nullable(UInt64), started_at String, "
    "failure_fingerprint String, raw_text String, report_url String, "
    "run_url String, change_url String, base_ref String, base_repo String, head_ref String, "
    "head_repo String, instance_type String, instance_id String, "
    "attributes String"
)

_RE_HEX = re.compile(r"0x[0-9a-fA-F]+|\b[0-9a-fA-F]{8,}\b")
_RE_NUM = re.compile(r"\d+")
_RE_WS = re.compile(r"\s+")


def failure_fingerprint(status, text: str) -> str:
    """A stable hash of the normalised failure text, for grouping recurring
    failures. Empty for non-failing rows or empty text. Normalisation strips
    volatile tokens (hex/uuids/addresses, then digits) and collapses whitespace.
    Deliberately simple — the column is advisory, not a key."""
    from .result import Result

    if status not in (Result.Status.FAIL, Result.Status.ERROR):
        return ""
    if not text:
        return ""
    t = text.lower()
    t = _RE_HEX.sub("", t)
    t = _RE_NUM.sub("", t)
    t = _RE_WS.sub(" ", t).strip()
    if not t:
        return ""
    return hashlib.sha1(t.encode("utf-8", "replace")).hexdigest()[:16]


def build_result_rows(result: Result, result_name_for_cidb: str) -> List[dict]:
    """Map a job ``Result`` (job row + its nested test-case rows) to
    :class:`ResultRecord` dicts."""
    from ._environment import _Environment
    from .cidb import CIDB
    from .info import Info
    from .utils import Utils

    env = _Environment.get()
    instance_type = ",".join(
        filter(None, [env.INSTANCE_TYPE, env.INSTANCE_LIFE_CYCLE])
    )
    base = ResultRecord(
        pr_number=env.PR_NUMBER,
        sha=env.SHA,
        workflow_name=env.WORKFLOW_NAME,
        run_attempt=env.RUN_ATTEMPT,
        job_name=result.name,
        stage_name="",
        test_name="",
        job_status=result.status,
        test_status="",
        job_duration_ms=int(result.duration * 1000) if result.duration else None,
        test_duration_ms=None,
        started_at=Utils.timestamp_to_str(result.start_time),
        failure_fingerprint=failure_fingerprint(result.status, result.info),
        raw_text=result.info,
        report_url=Info().get_job_report_url(),
        # Top/run report — the native-engine equivalent of the old GHA task_url
        # (a stable link to the whole run, same on every row).
        run_url=Info().get_report_url(),
        change_url=env.CHANGE_URL or env.COMMIT_URL,
        base_ref=env.BASE_BRANCH,
        base_repo=env.REPOSITORY,
        head_ref=env.BRANCH,
        head_repo=env.FORK_NAME,
        instance_type=instance_type,
        instance_id=env.INSTANCE_ID,
        # Host usage is a job-level metric; run_attempt is a column now.
        attributes=CIDB._host_usage_attributes(result.ext.get("metrics")),
    )
    rows = [dataclasses.asdict(base)]

    test_cases = CIDB._get_sub_result_with_test_cases(result, result_name_for_cidb)
    if test_cases:
        for tc in test_cases.results:
            rec = dataclasses.replace(base)
            rec.attributes = {}  # job-level only
            rec.stage_name = result_name_for_cidb or ""
            rec.test_name = tc.name
            rec.test_status = tc.status
            rec.test_duration_ms = int(tc.duration * 1000) if tc.duration else None
            if tc.start_time:
                rec.started_at = Utils.timestamp_to_str(tc.start_time)
            rec.raw_text = tc.info
            rec.failure_fingerprint = failure_fingerprint(tc.status, tc.info)
            rec.report_url = (
                base.report_url
                + f"&name_1={urllib.parse.quote(result.name, safe='')}"
            )
            rows.append(dataclasses.asdict(rec))
    return rows


def build_workflow_usage_row(usage: dict) -> Optional[dict]:
    """Map the workflow-usage aggregates to a single :class:`ResultRecord` dict
    (the synthetic summary row), or ``None`` when there is nothing to write."""
    from .cidb import CIDB
    from .info import Info
    from .utils import Utils

    attributes = CIDB.build_usage_attributes(**usage)
    if not attributes:
        return None
    info = Info()
    record = ResultRecord(
        pr_number=info.pr_number,
        sha=info.sha,
        workflow_name=info.workflow_name,
        run_attempt=usage.get("run_attempt", 1) or 1,
        job_name=info.workflow_name,
        stage_name="",
        test_name="",
        job_status="",  # synthetic usage row — carries no job status
        test_status="",
        job_duration_ms=0,
        test_duration_ms=0,
        started_at=Utils.timestamp_to_str(Utils.timestamp()),
        failure_fingerprint="",
        raw_text="",
        report_url=info.get_report_url(),
        run_url=info.get_report_url(),
        change_url=info.change_url or info.commit_url,
        base_ref=info.base_branch,
        base_repo=info.repo_name,
        head_ref=info.git_branch,
        head_repo=info.fork_name,
        instance_type=",".join(
            filter(None, [info.instance_type, info.instance_lifecycle])
        ),
        instance_id=info.instance_id,
        attributes=attributes,
    )
    return dataclasses.asdict(record)


# --------------------------------------------------------------------------- #
# Base
# --------------------------------------------------------------------------- #


class ResultExporter:
    """Runtime behaviour for one :class:`ResultExport` config. Subclasses own
    their transport and target; the call sites stay destination-agnostic."""

    destination: str = ""

    def __init__(self, workflow, config: ResultExport):
        self.workflow = workflow
        self.config = config

    @property
    def label(self) -> str:
        if self.config.label:
            return self.config.label
        target = self.config.table or self.config.bucket
        return f"{self.destination}:{target}" if target else self.destination

    def is_configured(self) -> Tuple[bool, str]:
        """``(ready, note)``. ``False`` with a non-fatal note when the
        destination is selected but not wired up, so the caller skips cleanly."""
        return True, ""

    def export_job_result(self, result: Result, result_name_for_cidb: str) -> None:
        raise NotImplementedError

    def export_workflow_usage(self, usage: dict) -> None:
        raise NotImplementedError

    # Optional per-test-case statistics link (internal CIDB only today).
    def supports_stats_link(self) -> bool:
        return False

    def get_stats_link(self, test_case_result: Result, job, env) -> str:
        return ""


# --------------------------------------------------------------------------- #
# cidb / external_cidb — ClickHouse over HTTP
# --------------------------------------------------------------------------- #


class CIDBExporter(ResultExporter):
    destination = CIDB

    def __init__(self, workflow, config: ResultExport):
        super().__init__(workflow, config)
        self._client = None  # set after a successful insert, for the stats link

    def _secret_name(self) -> str:
        # Empty config secret falls back to the internal connection, so a bare
        # enable_cidb=True keeps working with no RESULT_EXPORT set.
        from .settings import Settings

        return self.config.secret or Settings.SECRET_CI_DB_CONNECTION or ""

    # Default refined table. CI_DB_TABLE_NAME now names the LEGACY `checks`
    # table (written by legacy_cidb), so the refined `cidb` backend must NOT
    # fall back to it — it defaults to `praktika_checks`.
    default_table = "praktika_checks"

    def _database(self) -> Optional[str]:
        return self.config.database or None  # None => Settings.CI_DB_DB_NAME

    def _table(self) -> Optional[str]:
        return self.config.table or self.default_table

    def is_configured(self) -> Tuple[bool, str]:
        if not self._secret_name():
            return (
                False,
                f"NOTE: result export [{self.label}] has no connection secret "
                f"— skipping. (cidb falls back to SECRET_CI_DB_CONNECTION.)",
            )
        return True, ""

    def _connect(self):
        from .cidb import CIDB

        conn_secret = self.workflow.get_secret(self._secret_name())
        assert conn_secret
        return CIDB.from_connection_secret(
            conn_secret.get_value(),
            database=self._database(),
            table=self._table(),
        )

    def export_job_result(self, result: Result, result_name_for_cidb: str) -> None:
        rows = build_result_rows(result, result_name_for_cidb)
        self._client = self._connect()
        self._client.insert_rows([json.dumps(r) for r in rows])

    def export_workflow_usage(self, usage: dict) -> None:
        row = build_workflow_usage_row(usage)
        if row is None:
            print(f"NOTE: no workflow usage data to insert into [{self.label}]")
            return
        self._connect().insert_rows([json.dumps(row)])

    def supports_stats_link(self) -> bool:
        return self._client is not None

    # Stats-link column map; None selects the refined `cidb` schema. The legacy
    # exporter overrides it with the `checks` table's column names.
    stats_columns: Optional[dict] = None

    def _build_stats_link(
        self, client, test_case_result, job_name, failure_patterns, pr_base_branches
    ) -> str:
        from .settings import Settings

        return client.get_link_to_test_case_statistics(
            test_case_result.name,
            job_name=job_name,
            failure_patterns=failure_patterns,
            test_output=test_case_result.info,
            url=Settings.CI_DB_READ_URL,
            user=Settings.CI_DB_READ_USER,
            pr_base_branches=pr_base_branches,
            columns=self.stats_columns,
        )

    def get_stats_link(self, test_case_result: Result, job, env) -> str:
        if self._client is None:
            return ""
        from .settings import Settings

        return self._build_stats_link(
            self._client,
            test_case_result,
            job.name,
            Settings.TEST_FAILURE_PATTERNS,
            [env.BASE_BRANCH, Settings.MAIN_BRANCH],
        )

    def stats_link_for_test(
        self, test_case_result, job_name, failure_patterns, pr_base_branches
    ) -> str:
        """Read-only history link for a single test case, using this destination's
        table and column schema. No prior insert is needed — it reads via
        CI_DB_READ_URL. Used by issue-creation tooling that has no live export
        client, so the correct columns follow the configured exporter."""
        from .cidb import CIDB
        from .settings import Settings

        client = CIDB(
            url=Settings.CI_DB_READ_URL,
            database=self._database(),
            table=self._table(),
        )
        return self._build_stats_link(
            client, test_case_result, job_name, failure_patterns, pr_base_branches
        )


class ExternalCIDBExporter(CIDBExporter):
    destination = EXTERNAL_CIDB

    def _secret_name(self) -> str:
        return self.config.secret or ""  # no fallback — external must be explicit

    def is_configured(self) -> Tuple[bool, str]:
        # External needs an explicit secret AND table — the CI_DB_TABLE_NAME
        # fallback would wrongly target the internal table.
        if not self._secret_name() or not self.config.table:
            return (
                False,
                f"NOTE: result export [{self.label}] needs both a secret and a "
                f"table — skipping external CIDB insert.",
            )
        return True, ""

    # The stats-link UI points at the internal read replica; not wired externally.
    def supports_stats_link(self) -> bool:
        return False


# --------------------------------------------------------------------------- #
# s3_parquet — serverless data lake (immutable Parquet, instance role)
# --------------------------------------------------------------------------- #


class S3ParquetResultExporter(ResultExporter):
    destination = S3_PARQUET

    def is_configured(self) -> Tuple[bool, str]:
        if not self.config.bucket:
            return (
                False,
                f"NOTE: result export [{self.label}] has no bucket — skipping "
                f"s3_parquet insert.",
            )
        return True, ""

    def _write_and_upload(self, rows: List[dict], kind: str) -> None:
        if not rows:
            return
        from ._environment import _Environment
        from .s3 import S3
        from .utils import Utils

        env = _Environment.get()
        # Hive-partitioned, immutable key. One object per (job, instance, ms).
        date = (Utils.timestamp_to_str(Utils.timestamp()) or "")[:10] or "unknown"
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{env.WORKFLOW_NAME}-{kind}")
        name = f"{env.INSTANCE_ID or 'local'}-{int(Utils.timestamp() * 1000)}-{safe}.parquet"
        key = (
            f"{self.config.prefix.strip('/')}/date={date}/"
            f"pr={env.PR_NUMBER}/{name}"
        )
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tf:
            out_path = tf.name
        try:
            _write_parquet_chdb(rows, out_path)
            S3.put(s3_path=f"{self.config.bucket}/{key}", local_path=out_path)
            print(f"INFO: {len(rows)} rows written to s3://{self.config.bucket}/{key}")
        finally:
            try:
                os.remove(out_path)
            except OSError:
                pass

    def export_job_result(self, result: Result, result_name_for_cidb: str) -> None:
        self._write_and_upload(build_result_rows(result, result_name_for_cidb), "job")

    def export_workflow_usage(self, usage: dict) -> None:
        row = build_workflow_usage_row(usage)
        self._write_and_upload([row] if row else [], "usage")


# chDB is baked into the component-log exporter's isolated venv on praktika
# AMIs, not the runner/orchestrator runtime venv. Try an in-process import first
# (works wherever chDB is on the path); otherwise shell out to that venv's python.
_LOG_EXPORTER_PY = "/opt/praktika/log-exporter/venv/bin/python3"

_CHDB_CONVERT = (
    "import sys, chdb\n"
    "ndjson, out, schema = sys.argv[1], sys.argv[2], sys.argv[3]\n"
    "sql = \"SELECT * FROM file('%s','JSONEachRow','%s')\" % (ndjson, schema)\n"
    "r = chdb.query(sql, 'Parquet')\n"
    "data = r.bytes() if hasattr(r, 'bytes') else bytes(r)\n"
    "open(out, 'wb').write(data)\n"
)


def _write_parquet_chdb(rows: List[dict], out_path: str) -> None:
    """Write ``rows`` (ResultRecord dicts) to a Parquet file via chDB.
    ``attributes`` is serialised to a JSON string so the whole row is a flat
    object chDB reads as JSONEachRow. Uses an in-process ``import chdb`` when
    available, else the baked log-exporter venv as a subprocess."""
    import subprocess

    ndjson_path = out_path + ".ndjson"
    with open(ndjson_path, "w") as f:
        for r in rows:
            r = {**r, "attributes": json.dumps(r.get("attributes") or {})}
            f.write(json.dumps(r) + "\n")
    sql = f"SELECT * FROM file('{ndjson_path}', 'JSONEachRow', '{_PARQUET_SCHEMA}')"
    try:
        try:
            import chdb

            result = chdb.query(sql, "Parquet")
            data = result.bytes() if hasattr(result, "bytes") else bytes(result)
            with open(out_path, "wb") as f:
                f.write(data)
        except ImportError:
            if not os.path.exists(_LOG_EXPORTER_PY):
                raise RuntimeError(
                    "chdb is not importable and the log-exporter venv "
                    f"[{_LOG_EXPORTER_PY}] is absent — cannot write Parquet"
                )
            subprocess.run(
                [_LOG_EXPORTER_PY, "-c", _CHDB_CONVERT, ndjson_path, out_path, _PARQUET_SCHEMA],
                check=True,
            )
    finally:
        try:
            os.remove(ndjson_path)
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# Registry / factory
# --------------------------------------------------------------------------- #

_REGISTRY = {
    CIDB: CIDBExporter,
    EXTERNAL_CIDB: ExternalCIDBExporter,
    S3_PARQUET: S3ParquetResultExporter,
}


def _resolve_factory(destination: str):
    """Map a destination string to its exporter class. ``legacy_cidb`` lives in
    a separate module and is imported lazily to avoid a circular import."""
    if destination in _REGISTRY:
        return _REGISTRY[destination]
    if destination == LEGACY_CIDB:
        from .result_export_legacy import LegacyCIDBExporter

        return LegacyCIDBExporter
    return None


def configured_result_export() -> List[ResultExport]:
    """The project's selected destination configs. Defaults to a single internal
    CIDB so a bare ``enable_cidb=True`` keeps today's behaviour."""
    from .settings import Settings

    configs = normalize_result_export(getattr(Settings, "RESULT_EXPORT", None))
    return configs or [ResultExport(CIDB)]


def stats_link_exporter() -> Optional["CIDBExporter"]:
    """The configured CIDB-family exporter for read-only test-history links, or
    ``None``. No workflow/secret is required — the link reads via CI_DB_READ_URL,
    so this instantiates the exporter with ``workflow=None`` just to carry its
    table/column schema. Used by issue tooling (e.g. check_ci) so the history
    query matches whichever schema the project writes."""
    for config in configured_result_export():
        factory = _resolve_factory(config.destination)
        if factory is None:
            continue
        exporter = factory(None, config)
        if isinstance(exporter, CIDBExporter):
            return exporter
    return None


def build_result_exporters(workflow) -> List[ResultExporter]:
    """Instantiate the configured exporters for ``workflow``. Unknown
    destinations are skipped with a warning rather than failing the run."""
    exporters: List[ResultExporter] = []
    for config in configured_result_export():
        factory = _resolve_factory(config.destination)
        if factory is None:
            print(
                f"WARNING: unknown result-export destination [{config.destination}] "
                f"— skipping. Known: {', '.join(_DESTINATIONS)}"
            )
            continue
        exporters.append(factory(workflow, config))
    return exporters
