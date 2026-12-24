import json
import time
import urllib
from typing import List, Optional

from .result import Result
from .settings import Settings
from .usage import ComputeUsage, PipelineUtilization, StorageUsage
from .utils import Utils


class CIDBTimeoutError(RuntimeError):
    """CIDB was unavailable: the last attempt of a request timed out on the
    client side or found the server out of memory, or the connection was still
    refused after `CIDB.refused_retry_sec`, and no attempt got another error
    answer."""


class CIDB:
    """ClickHouse-over-HTTP transport for result export. The row schema and
    per-destination routing live in ``praktika.result_export``; this class only
    POSTs rows (``insert_rows``), runs reads (``query`` / ``check``) and builds
    the test-case statistics link + shared metric attributes."""

    def __init__(
        self,
        url,
        user=None,
        passwd=None,
        refused_retry_sec=0,
        database=None,
        table=None,
    ):
        # Falsy user/passwd (None, empty string, JSON null) means "send no
        # auth header" — used when the runner-facing CH user is configured
        # with <no_password/> + a network ACL on the server side.
        # Normalize to a trailing slash: POSTs append `?query=...`, so the path
        # must end in `/`. A bare path (e.g. an S3-proxy route `.../cidb-ext-write`)
        # would otherwise not match the proxy's `/<path>/*` route and silently
        # return an empty 200 — a lost insert. Harmless for a host-only URL
        # (`http://host:8123` -> `http://host:8123/`, the ClickHouse root).
        self.url = (url.rstrip("/") + "/") if url else url
        self.auth = {}
        if user:
            self.auth["X-ClickHouse-User"] = user
        if passwd:
            self.auth["X-ClickHouse-Key"] = passwd
        # With 0, a refused connection fails like any other error after `retries`.
        self.refused_retry_sec = refused_retry_sec
        # Per-instance DB/table overrides. None keeps today's behaviour: fall
        # back to the Settings.CI_DB_* globals (the internal native CIDB). A
        # second destination (e.g. the external `praktika_checks` table in
        # another database) sets these instead of mutating the globals.
        self.database = database
        self.table = table

    @classmethod
    def from_connection_secret(
        cls, connection_str: str, database=None, table=None
    ) -> "CIDB":
        """Build a CIDB from a JSON connection blob in SSM Parameter Store.

        The blob must have a ``url`` field and may have ``user``/``password``
        fields. Null/empty/missing user or password mean "send no auth" so
        the runner side stays creds-free when the server enforces auth via
        network ACLs (`<no_password/>` user scoped to the VPC CIDR).

        Example::

            {"url": "http://10.0.42.144:8123", "user": null, "password": null}
            {"url": "http://...", "user": "admin", "password": "..."}
        """
        data = json.loads(connection_str)
        return cls(
            url=data["url"],
            user=data.get("user"),
            passwd=data.get("password"),
            database=database or data.get("database"),
            table=table or data.get("table"),
        )

    def get_link_to_test_case_statistics(
        self,
        test_name: str,
        job_name: Optional[str] = None,
        failure_patterns=None,
        test_output="",
        url="",
        user="",
        pr_base_branches: Optional[List[str]] = None,
        columns: Optional[dict] = None,
    ) -> str:
        """
        Build a link to query CI DB statistics for a specific test case.

        The generated link includes a SQL query that filters historical failures by the same pattern
        found in the current test output. This helps narrow down similar failures and check their history.

        Args:
            test_name: Name of the test case
            job_name: Optional job name for filtering
            failure_patterns: List of substring patterns configured in CI settings (Settings.TEST_FAILURE_PATTERNS)
            test_output: The current test failure output to match against patterns
            url: Optional base URL (defaults to self.url)
            user: Optional username for ClickHouse Play authentication
            pr_base_branches: Optional list of base branches to include PR runs. If provided, includes PRs targeting any of these branches. If omitted, only main branch runs are included.

        Pattern Matching Logic:
            - Scans test_output for first matching pattern from failure_patterns list
            - If match found: adds "AND test_context_raw LIKE '%pattern%'" filter to SQL query
            - If no match: adds commented placeholder for manual editing
            - This ensures the CIDB link in PR comments and CI reports shows only relevant historical failures

        Returns:
            URL with base64-encoded SQL query for viewing test failure history
        """
        # Basic sanitization for SQL string literals
        tn = (test_name or "").replace("'", "''")
        jn = (job_name or "").replace("'", "''") if job_name else None
        # Query the table this client writes to (e.g. the refined
        # `praktika_checks`), not the global CI_DB_TABLE_NAME (the legacy table).
        # Qualify it with the effective database so the link works when the
        # exporter targets a non-default DB (the Play reader's default may differ).
        table = self.table or Settings.CI_DB_TABLE_NAME or "checks"
        database = self.database or Settings.CI_DB_DB_NAME
        if database:
            table = f"{database}.{table}"
        # Column names default to the refined schema; the legacy backend passes
        # its own map so the same query shape serves the old `checks` table.
        cols = columns or {}
        c_started = cols.get("started_at", "started_at")
        c_pr = cols.get("pr_number", "pr_number")
        c_job = cols.get("job_name", "job_name")
        c_raw = cols.get("raw_text", "raw_text")

        # Find first matching failure pattern in test output
        matched_pattern = None
        if failure_patterns and test_output:
            for pattern in failure_patterns:
                if pattern in test_output:
                    # Sanitize pattern for SQL and use first match
                    matched_pattern = pattern.replace("'", "''")
                    break

        # Build failure pattern filter line
        if matched_pattern:
            failure_filter = f"    AND {c_raw} LIKE '%{matched_pattern}%'"
        else:
            # Add commented placeholder for manual editing
            failure_filter = f"    -- AND {c_raw} LIKE '%pattern%'  -- uncomment and edit to filter by failure pattern"

        # Build PR filter based on pr_base_branches parameter
        if pr_base_branches:
            pr_base_branches = list(set(pr_base_branches))
            # Sanitize branch names and build IN clause
            sanitized_branches = [
                branch.replace("'", "''") for branch in pr_base_branches
            ]
            branches_list = ", ".join(f"'{branch}'" for branch in sanitized_branches)
            # Include both main branch runs and PRs targeting any of the specified base branches
            pr_filter = f"    AND ({c_pr} = 0 OR base_ref IN ({branches_list}))"
        else:
            # Only include main branch runs
            pr_filter = f"    AND {c_pr} = 0"

        query = f"""\
WITH
    90 AS interval_days
SELECT
    toStartOfDay({c_started}) AS day,
    count() AS failures,
    groupUniqArray({c_pr}) AS prs,
    any(report_url) AS report_url
FROM {table}
WHERE (now() - toIntervalDay(interval_days)) <= {c_started}
    AND test_name = '{tn}'
    -- AND {c_job} = '{jn}'
    AND test_status IN ('FAIL', 'ERROR')
{pr_filter}
{failure_filter}
GROUP BY day
ORDER BY day DESC
"""

        # Compose base URL, optionally attaching user parameter. rstrip the
        # normalized trailing slash so "{base}/play" / "{base}#query" stay clean.
        base = (url or self.url or "").rstrip("/")
        if user:
            sep = "&" if "?" in base else "?"
            base = f"{base}/play{sep}user={urllib.parse.quote(user, safe='')}&run=1"
        return f"{base}#{Utils.to_base64(query)}"

    @classmethod
    def _get_sub_result_with_test_cases(
        cls, result: Result, result_name_for_cidb
    ) -> Optional[Result]:
        if not result_name_for_cidb:
            return result
        for r in result.results:
            if r.name == result_name_for_cidb:
                return r
        return None

    @staticmethod
    def _host_usage_attributes(metrics) -> dict:
        """Build the per-job ``attributes`` payload from the compacted host
        metrics dict (see ``HostMetricsCollector``): peak CPU/iowait/RAM/disk
        usage and PSI stall totals. Returns a flat dict of scalar leaves (no
        nested objects/arrays) for the ``attributes`` JSON column, or ``{}``
        when metrics are missing or predate the ``peaks`` schema."""
        if not metrics or not metrics.get("peaks"):
            return {}
        peaks = metrics.get("peaks", {})
        averages = metrics.get("averages", {})
        psi = metrics.get("psi", {})
        attrs = {
            "host_cpu_count": metrics.get("cpu_count"),
            "host_duration_s": metrics.get("duration"),
            "host_mem_total_gb": metrics.get("mem_total_gb"),
            "host_cpu_peak_pct": peaks.get("cpu"),
            "host_iowait_peak_pct": peaks.get("iowait"),
            "host_mem_peak_pct": peaks.get("mem"),
            "host_mem_peak_gb": peaks.get("mem_gb"),
            "host_cpu_avg_pct": averages.get("cpu"),
            "host_iowait_avg_pct": averages.get("iowait"),
            "host_mem_avg_pct": averages.get("mem"),
        }
        if "disk_total_gb" in metrics:
            attrs["host_disk_total_gb"] = metrics.get("disk_total_gb")
            attrs["host_disk_peak_pct"] = peaks.get("disk")
            attrs["host_disk_peak_gb"] = peaks.get("disk_gb")
            if "disk" in averages:
                attrs["host_disk_avg_pct"] = averages.get("disk")
        if psi:
            attrs["host_cpu_stall_s"] = psi.get("cpu_s")
            attrs["host_mem_stall_s"] = psi.get("mem_some_s")
            attrs["host_mem_stall_all_s"] = psi.get("mem_full_s")
            attrs["host_io_stall_s"] = psi.get("io_some_s")
            attrs["host_io_stall_all_s"] = psi.get("io_full_s")
        return {k: v for k, v in attrs.items() if v is not None}

    @classmethod
    def build_usage_attributes(
        cls,
        pipeline_utilization: Optional[PipelineUtilization] = None,
        storage_usage: Optional[StorageUsage] = None,
        compute_usage: Optional[ComputeUsage] = None,
        job_counts: Optional[dict] = None,
        start_time: Optional[float] = None,
        duration_s: Optional[float] = None,
        workflow_status: str = "",
        run_attempt: int = 1,
    ) -> dict:
        """Assemble the workflow-level ``attributes`` JSON payload (pipeline /
        storage / compute usage). Shared by every result-export backend so they
        all carry identical usage data on the summary row."""
        attributes: dict = {}
        if workflow_status:
            # The summary row's job_status is left empty (it must not be mistaken
            # for the workflow's own status). The real workflow status — a
            # praktika-native Result.Status string — is carried here instead.
            attributes["pipeline_status"] = workflow_status
        if start_time:
            # Actual pipeline start (first job), unlike the row's started_at
            # which is stamped when this final job writes the summary.
            attributes["pipeline_start_time"] = Utils.timestamp_to_str(start_time)
        if duration_s is not None:
            # Whole-pipeline wall-clock duration (first job start to last job
            # end), distinct from pipeline_wall_time_s which sums job runtimes.
            attributes["pipeline_duration_s"] = round(duration_s, 1)
        for bucket, count in (job_counts or {}).items():
            attributes[f"pipeline_{bucket}_jobs"] = count
        # Highest per-job attempt in the run (1-based). >1 means at least one job
        # was re-run, so these usage totals reflect the latest attempt of each job
        # and understate the resources actually consumed across attempts — a
        # consumer can filter these rows out of clean-run baselines.
        if run_attempt > 1:
            attributes["pipeline_max_run_attempt"] = run_attempt
        if pipeline_utilization and pipeline_utilization.jobs:
            for key, value in pipeline_utilization.to_summary().items():
                attributes[f"pipeline_{key}"] = value
        if storage_usage and (storage_usage.uploaded or storage_usage.downloaded):
            attributes["storage_uploaded_bytes"] = storage_usage.uploaded
            attributes["storage_uploaded_items"] = len(storage_usage.uploaded_details)
            attributes["storage_downloaded_bytes"] = storage_usage.downloaded
            attributes["storage_downloaded_items"] = len(
                storage_usage.downloaded_details
            )
        if compute_usage and compute_usage.runners_usage:
            # runner type -> accumulated seconds across all its jobs.
            attributes["compute_usage_seconds"] = {
                runner_str: round(usage, 1)
                for runner_str, usage in compute_usage.runners_usage.items()
            }
        return attributes

    def _post_with_retries(self, params, data, timeout, retries, what):
        """POST to CI DB, backing off progressively on transport errors and on
        non-OK responses alike: `requests` does not raise for 4xx/5xx."""
        # Imported here so that local runs, which never post to CI DB, work without `requests`.
        import requests

        # At `max_concurrent_queries` the server waits this long for a free slot
        # instead of rejecting the request with TOO_MANY_SIMULTANEOUS_QUERIES.
        params = {**params, "queue_max_wait_ms": int(timeout * 1000) // 2}
        deadline = time.monotonic() + self.refused_retry_sec
        answered_error = False
        retry = 0
        while True:
            retry += 1
            refused = False
            try:
                response = requests.post(
                    url=self.url,
                    params=params,
                    data=data,
                    headers=self.auth,
                    timeout=timeout,
                )
                if response.ok:
                    return response
                # An overloaded server times out some requests and rejects others for lack of memory.
                overloaded = "(total) memory limit exceeded" in response.text
                # Any other answer is an error of the request itself.
                answered_error = answered_error or not overloaded
                error = f"{what} failed, response code [{response.status_code}], body [{response.text}]"
            except Exception as ex:
                overloaded = isinstance(ex, requests.exceptions.Timeout)
                refused = not isinstance(
                    ex, requests.exceptions.ProxyError
                ) and "Connection refused" in str(ex)
                error = f"{what} failed, exception [{ex}]"

            if refused and self.refused_retry_sec and not answered_error:
                remaining = deadline - time.monotonic()
                print(
                    f"WARNING: CIDB {error} - attempt {retry}, {max(remaining, 0):.0f} s left to retry"
                )
                if remaining <= 0:
                    raise CIDBTimeoutError(f"CIDB {error}")
                time.sleep(min(2**retry, remaining))
                continue
            print(f"WARNING: CIDB {error} - attempt {retry}/{retries}")
            if retry >= retries:
                if overloaded and not answered_error:
                    raise CIDBTimeoutError(f"CIDB {error}")
                raise RuntimeError(f"CIDB {error}")
            time.sleep(2**retry)

    def query(self, query: str, retries: int = 5, log_level="warning", timeout=None):
        """
        Executes a SELECT query on CI DB with retry support.

        :param query: SQL query string
        :param retries: Number of retry attempts on failure
        :param timeout: Per-attempt timeout in seconds, `Settings.CI_DB_QUERY_TIMEOUT_SEC` by default
        :return: Response text if successful
        """
        params = {
            "database": self.database or Settings.CI_DB_DB_NAME,
        }

        if log_level:
            params["send_logs_level"] = log_level

        return self._post_with_retries(
            params=params,
            data=query.encode(),
            timeout=timeout or Settings.CI_DB_QUERY_TIMEOUT_SEC,
            retries=retries,
            what="query",
        ).text

    @staticmethod
    def _prepare_request_body(data):
        if isinstance(data, str):
            return data.encode("utf-8")
        return data

    def insert_rows(self, jsons, retries=3, table=""):
        """Insert JSONEachRow records into `table`, by default the main results
        table. Jobs that keep their own table in the CI database pass it here,
        e.g. the `Revert CI regressions` job and `checks_investigated`."""
        table = table or self.table or Settings.CI_DB_TABLE_NAME
        assert table
        params = {
            "database": self.database or Settings.CI_DB_DB_NAME,
            "query": f"INSERT INTO {table} FORMAT JSONEachRow",
            "date_time_input_format": "best_effort",
            "send_logs_level": "warning",
        }

        response = self._post_with_retries(
            params=params,
            data=self._prepare_request_body("\n".join(jsons)),
            timeout=Settings.CI_DB_INSERT_TIMEOUT_SEC,
            retries=retries,
            what="insert",
        )
        print(response.text)
        print(f"INFO: {len(jsons)} rows inserted into CIDB")

    def check(self):
        # Create a session object
        params = {
            "database": self.database or Settings.CI_DB_DB_NAME,
            "query": "SELECT 1",
        }
        try:
            response = self._post_with_retries(
                params=params,
                data="",
                timeout=Settings.CI_DB_INSERT_TIMEOUT_SEC,
                retries=3,
                what="smoke test",
            )
        except Exception as ex:
            return False, f"CIDB: ERROR: no connection to CI DB [{ex}]"

        # A 200 with a non-JSON body (proxy or login page) stays a failed
        # precheck instead of aborting workflow generation
        try:
            payload = response.json()
        except ValueError as ex:
            return (
                False,
                f"ERROR: CI DB smoke test got a non-JSON body [{ex}]: {response.text[:200]}",
            )

        if not payload == 1:
            return False, f"ERROR: CI DB smoke test failed [select 1 ==> {payload}]"
        return True, ""
