import argparse
import csv
import http.client
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from shlex import quote
from threading import Thread

import yaml

from ci.defs.defs import (
    NIGHTLY_PERF_PLACEMENT,
    S3_REPORT_BUCKET_HTTP_ENDPOINT,
    BuildTypes,
    JobNames,
)
from ci.jobs.scripts import log_export
from ci.jobs.scripts.cidb_cluster import CIDBCluster
from ci.jobs.scripts.dataset_download import (
    PERFORMANCE_DATASETS,
    download_and_extract_datasets,
    iceberg_database_queries,
)
from ci.jobs.scripts.perf import code_layout, s3_service, test_discovery
from ci.praktika._environment import _Environment
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.settings import Settings
from ci.praktika.utils import MetaClasses, Shell, Utils

temp_dir = f"{Utils.cwd()}/ci/tmp"
perf_wd = f"{temp_dir}/perf_wd"
db_path = f"{perf_wd}/db0"
perf_right = f"{perf_wd}/right"
perf_left = f"{perf_wd}/left"
perf_right_config = f"{perf_right}/config"
perf_left_config = f"{perf_left}/config"
raw_query_metrics_path = f"{perf_wd}/analyze/raw-query-metrics-upload.tsv"

# Settings for the report-building clickhouse-local (post-processing, not the
# measured servers). Keep in sync with CHPC_REPORT_LOCAL_{QUERY,SERVER}_SETTINGS
# in compare.sh.
REPORT_LOCAL_QUERY_SETTINGS = [
    # Report-building invocations run concurrently and must not share (and lock)
    # the default designated data directory in the home directory.
    "--tmp",
    # Keep report aggregations in RAM: report/tmp cannot hold a spill of the
    # heaviest randomization queries, so spilling only fails with NOT_ENOUGH_SPACE.
    "--max_bytes_before_external_group_by=0",
    "--max_bytes_ratio_before_external_group_by=0",
    "--max_bytes_before_external_sort=0",
    "--max_bytes_ratio_before_external_sort=0",
]
REPORT_LOCAL_SERVER_SETTINGS = [
    # Track each process against its own RSS, not the job cgroup (MEMORY_LIMIT_EXCEEDED).
    "--",
    "--memory_worker_use_cgroup=0",
]

# The learned per-query thresholds: 1.5 times the 0.99 quantile of what `MasterCI`
# measured for the query over a month. The job does not compute them: that reads
# every metric of a month of master runs, over 1 TB, which the `play` user may not
# (`TOO_MANY_BYTES`), and the answer is the same for every job of a day. CIDB
# computes them once a day instead. The refreshable materialized view
# `perf_query_thresholds_mv` appends the result of this query to
# `HISTORICAL_THRESHOLDS_TABLE`, with the time of the refresh in `computed_at`:
#
#     SELECT test, query_index,
#         quantileExact(0.99)(abs(diff)) * 1.5 AS max_diff,
#         quantileExactIf(0.99)(stat_threshold, abs(diff) < stat_threshold) * 1.5 AS max_stat_threshold,
#         query_display_name
#     FROM query_metrics_v2
#     -- We use results at least one week in the past, so that the current
#     -- changes do not immediately influence the statistics, and we have
#     -- some time to notice that something is wrong.
#     WHERE event_date BETWEEN today() - INTERVAL 1 MONTH - INTERVAL 1 WEEK AND today() - INTERVAL 1 WEEK
#         AND metric = 'client_time'
#         AND pr_number = 0
#         AND workflow_name = 'MasterCI'
#         -- The same runs, selected by the key prefix so that the PR runs are not read.
#         AND new_sha IN (
#             SELECT new_sha FROM perf_test_times_v1
#             -- The job writes both tables, so their dates differ by a day at most.
#             WHERE event_date BETWEEN today() - INTERVAL 1 MONTH - INTERVAL 1 WEEK - INTERVAL 1 DAY
#                     AND today() - INTERVAL 1 WEEK + INTERVAL 1 DAY
#                 AND pr_number = 0
#                 AND workflow_name = 'MasterCI')
#     -- The display name is part of the key: compare.sh joins this file on all three.
#     GROUP BY test, query_index, query_display_name
#     HAVING count() > 100
HISTORICAL_THRESHOLDS_TABLE = "perf_query_thresholds_v1"

GET_HISTORICAL_TRESHOLDS_QUERY = f"""\
SELECT test, query_index, max_diff, max_stat_threshold, query_display_name
FROM {HISTORICAL_THRESHOLDS_TABLE}
-- The newest snapshot. One that was not refreshed for a week is not used: the
-- answer is then empty, and the queries are judged without their learned thresholds.
WHERE computed_at = (
    SELECT max(computed_at) FROM {HISTORICAL_THRESHOLDS_TABLE}
    WHERE computed_at >= now() - INTERVAL 1 WEEK)"""

INSERT_HISTORICAL_DATA = """\
INSERT INTO query_metrics_v2
(
    event_date,
    event_time,
    pr_number,
    old_sha,
    new_sha,
    test,
    query_index,
    query_display_name,
    metric,
    old_value,
    new_value,
    diff,
    stat_threshold,
    arch,
    workflow_name,
    base_branch,
    report_url,
    instance_type,
    instance_id
)
SELECT
    '{EVENT_DATE}' AS event_date,
    '{EVENT_DATE_TIME}' AS event_time,
    {PR_NUMBER} AS pr_number,
    '{REF_SHA}' AS old_sha,
    '{CUR_SHA}' AS new_sha,
    test,
    query_index,
    query_display_name,
    metric_name AS metric,
    old_value,
    new_value,
    diff,
    stat_threshold,
    '{ARCH}' AS arch,
    '{WORKFLOW_NAME}' AS workflow_name,
    '{BASE_BRANCH}' AS base_branch,
    '{REPORT_URL}' AS report_url,
    '{INSTANCE_TYPE}' AS instance_type,
    '{INSTANCE_ID}' AS instance_id
FROM input(
    'metric_name String,
     old_value Float64,
     new_value Float64,
     diff Float64,
     ratio_display_text String,
     stat_threshold Float64,
     test String,
     query_index Int32,
     query_display_name String,
     changed_threshold Float64,
     unstable_threshold Float64'
) FORMAT TSV"""

# Praktika expands exactly this sub-result into per-test-case CIDB rows: it is the
# `result_name_for_cidb` of both performance jobs (ci/defs/job_configs.py).
CIDB_TEST_CASES_RESULT_NAME = "Tests"

RAW_QUERY_METRICS_TABLE = "query_metric_runs_v1"
HISTORICAL_DATA_TABLE = "query_metrics_v2"
# The public read-only endpoint the job reads the history in `HISTORICAL_DATA_TABLE` from.
PLAY_CIDB_URL = "https://xy8c38q4lw.us-east-2.aws.clickhouse-staging.com/?user=play"

# --- Aggregate report tables on the play cluster --------------------------
# These capture everything that used to only live in the static HTML report
# (Test Times, Test Performance Changes, Backward-incompatible queries,
# Skipped tests, Run errors, async Metric Changes, Tested commits) plus the
# collapsed flamegraph stacks. See ci/jobs/scripts/perf/README-db.md for DDL.

TEST_TIMES_TABLE = "perf_test_times_v1"
TEST_PERF_CHANGES_TABLE = "perf_test_perf_changes_v1"
PARTIAL_QUERIES_TABLE = "perf_partial_queries_v1"
SKIPPED_TESTS_TABLE = "perf_skipped_tests_v1"
RUN_ERRORS_TABLE = "perf_run_errors_v1"
# Run warnings share the run errors table, told apart by this `test` value.
RUN_WARNING_TEST = "(warning)"
METRIC_CHANGES_TABLE = "perf_metric_changes_v1"
FLAMEGRAPH_STACKS_TABLE = "perf_flamegraph_stacks_v1"
CIDB_CHUNK_ROWS = 250_000

# --- Performance dashboard gate -------------------------------------------
# The dashboard classifies every changed query of a shard with a confidence
# tier that combines the raw per-run samples of both sides, the quantile shift,
# and the recent master history of the same query. The job sends it the shard's
# measurements, so the verdict does not wait for the uploads of the REPORT
# stage to become visible. In `master_head` mode that tier, not the per-shard
# "N slower" count, decides the Praktika status: see `perf_dashboard_gate`.
PERF_DASHBOARD_URL = "https://performance.ci.clickhouse.com"
PERF_DASHBOARD_API_URL = f"{PERF_DASHBOARD_URL}/api/v1"
# The metric the gate looks at; compare.sh classifies queries by the same one.
DASHBOARD_GATE_METRIC = "client_time"
# Confidence tiers of a slowdown that fail the check. `likely_regression` and
# `noise` rows are reported in the dashboard but do not block.
DASHBOARD_BLOCKING_TIERS = frozenset({"confirmed_regression"})
# The metrics of a query that are sent to the dashboard: the gate metric and
# the four its change detector reads with it.
DASHBOARD_JUDGE_METRICS = frozenset(
    {
        DASHBOARD_GATE_METRIC,
        "OSCPUVirtualTimeMicroseconds",
        "UserTimeMicroseconds",
        "RealTimeMicroseconds",
        "memory_usage",
    }
)
# The uploads the dashboard shows a shard from and judges later runs against:
# the raw samples, the per-query comparison and the test times. The gate fails
# a shard that is missing one of them.
DASHBOARD_INPUT_TABLES = (RAW_QUERY_METRICS_TABLE, HISTORICAL_DATA_TABLE, TEST_TIMES_TABLE)
# How long the REPORT-stage uploads and the dashboard's verdict may take
# together, counted from the start of the uploads.
DASHBOARD_INGEST_TIMEOUT_SEC = 600
DASHBOARD_POLL_INTERVAL_SEC = 15
# Without a dashboard verdict, a PR shard is not failed on a slower query that at least this many other PRs
# had at this fraction of its difference or more, on the same arch within this many days.
FALLBACK_SHARED_MIN_OTHER_PRS = 3
FALLBACK_SHARED_MIN_FRACTION = 0.8
FALLBACK_SHARED_DAYS = 7
# A PR fails when a query of a test it adds or changes has at least this many runs on the
# tested server and corr(run number, time) and time(last run) / time(first run) above these.
# If the PR changes only files under tests/ and the reference is a build made like its own, the reference server's
# runs must also have one of the two above these.
RUN_TREND_MIN_RUNS = 5
RUN_TREND_MIN_CORR = 0.8
RUN_TREND_MIN_GROWTH = 1.2
RUN_TREND_README = (
    "https://github.com/ClickHouse/ClickHouse/blob/master/tests/performance/README.md"
    "#queries-whose-time-keeps-growing-with-each-run"
)
# It also fails when such a query is unstable: marked changed or unstable by the report if both servers run the same
# code and ran the query, else with at least RUN_TREND_MIN_RUNS tested runs whose stddev is above this fraction of
# their median.
UNSTABLE_MAX_RELATIVE_STDDEV = 0.5
UNSTABLE_README = (
    "https://github.com/ClickHouse/ClickHouse/blob/master/tests/performance/README.md"
    "#unstable-queries-in-a-new-or-changed-test"
)
# It also reruns such a test this many times with the tested build on both servers, within this many seconds, and fails
# when the report would mark a query changed or unstable in RERUN_MIN_FLAGGED reruns, or when in one rerun the two servers
# read a different number of parts for it and the report would show it as changed.
CHANGED_TEST_RERUNS = 5
CHANGED_TEST_RERUN_BUDGET_SEC = 600
RERUN_MIN_FLAGGED = 2
# The report's thresholds of a query without a row in `report/thresholds.tsv`, and how much lower it shows a change.
REPORT_CHANGED_FLOOR = 0.15
REPORT_UNSTABLE_FLOOR = 0.25
REPORT_SHOW_MARGIN = 0.05
# A few seconds after praktika started the job's timeout: the time the job has left is counted from here.
JOB_START = time.monotonic()
# Kept free at the end of the job: a dashboard poll in flight at the deadline, the end of a cut
# confirmation rerun, the fallback's CIDB lookup, the uploads' minimum below, packing the logs and
# writing the result.
JOB_END_RESERVE_SEC = 300
# The uploads, and the dashboard gate after them, get at least this long, however late the job is.
DASHBOARD_MIN_UPLOAD_SEC = 60
# compare.sh's confirmation reruns end this long before `job_end`: after them, the rest of the report,
# the uploads and the dashboard gate take up to about ten minutes.
CONFIRM_END_RESERVE_SEC = 600
# The tests and the log export of a `master_head` run that is not nightly end this long before `job_end`,
# so that the report fits into the job timeout.
TESTS_END_RESERVE_SEC = 600
# The dashboard confirmation's reruns end this long before its timeout: compare.sh then stops a cut rerun
# (`timeout -k 10`) and the servers and computes the statistics of the placements it measured.
DASHBOARD_CONFIRM_END_RESERVE_SEC = 30
# Longest pause between the attempts of an upload in `DASHBOARD_INPUT_TABLES` that CIDB failed.
CIDB_UPLOAD_RETRY_INTERVAL_SEC = 60
# Pause between the log export flushes of a nightly run.
NIGHTLY_FLUSH_INTERVAL_SEC = 900
# Total time of the profile runs of the changed queries in one shard (like `profile_seconds_left` in compare.sh).
PROFILE_BUDGET_SEC = 600

ch_uploads_dir = f"{perf_wd}/analyze/ch-uploads"
flamegraph_upload_path = f"{ch_uploads_dir}/flamegraph-stacks.tsv"

# Common per-row metadata columns and their SELECT expressions. Placeholders
# are filled by get_insert_metadata() + job/PR info via .format() below.
COMMON_META_COLUMNS = [
    "event_date",
    "check_start_time",
    "pr_number",
    "old_sha",
    "new_sha",
    "arch",
    "baseline_kind",
    "workflow_name",
    "base_branch",
    "report_url",
    "instance_type",
    "instance_id",
]

COMMON_META_SELECT = """\
    '{EVENT_DATE}' AS event_date,
    '{CHECK_START_TIME}' AS check_start_time,
    {PR_NUMBER} AS pr_number,
    '{REF_SHA}' AS old_sha,
    '{CUR_SHA}' AS new_sha,
    '{ARCH}' AS arch,
    '{BASELINE_KIND}' AS baseline_kind,
    '{WORKFLOW_NAME}' AS workflow_name,
    '{BASE_BRANCH}' AS base_branch,
    '{REPORT_URL}' AS report_url,
    '{INSTANCE_TYPE}' AS instance_type,
    '{INSTANCE_ID}' AS instance_id"""


def _make_insert_query(table, table_columns, input_schema, select_exprs, where=None):
    """Build INSERT INTO {table} ... SELECT ... FROM input('...') [WHERE ...] FORMAT TSV.

    `table_columns` is the list of non-metadata column names written to in the
    target table; `select_exprs` is the parallel list of SELECT expressions
    (can be bare column names or arbitrary expressions referring to columns
    produced by input()).
    """
    all_cols = COMMON_META_COLUMNS + list(table_columns)
    select_all = COMMON_META_SELECT + ",\n    " + ",\n    ".join(select_exprs)
    where_clause = f"WHERE {where}" if where else ""
    return (
        f"INSERT INTO {table}\n"
        f"(\n    " + ",\n    ".join(all_cols) + "\n)\n"
        "SELECT\n" + select_all + "\n"
        "FROM input('" + input_schema + "')\n"
        + where_clause + "\n"
        "FORMAT TSV"
    )


# --- Per-table configs for aggregate report uploads -----------------------
# Each entry describes how to ingest one TSV produced by compare.sh::report()
# into one table on the play cluster.

REPORT_UPLOADS = [
    {
        "table": TEST_TIMES_TABLE,
        "source": f"{perf_wd}/report/test-times.tsv",
        "table_columns": [
            "test",
            "wall_clock_sec",
            "total_client_sec",
            "queries",
            "longest_query_sec",
            "avg_query_sec",
            "shortest_query_sec",
            "runs",
        ],
        "input_schema": (
            "test String, wall_clock_sec Float64, total_client_sec Float64, "
            "queries UInt32, longest_query_sec Float64, avg_query_sec Float64, "
            "shortest_query_sec Float64, runs UInt32"
        ),
        "select_exprs": [
            "test",
            "wall_clock_sec",
            "total_client_sec",
            "queries",
            "longest_query_sec",
            "avg_query_sec",
            "shortest_query_sec",
            "runs",
        ],
        # Skip the aggregate 'Total' row that compare.sh appends - UI can sum.
        "where": "test != 'Total'",
    },
    {
        "table": TEST_PERF_CHANGES_TABLE,
        "source": f"{perf_wd}/report/test-perf-changes.tsv",
        "table_columns": [
            "test",
            "times_speedup",
            "queries",
            "bad",
            "changed",
            "unstable",
        ],
        "input_schema": (
            "test String, times_speedup_str String, queries UInt32, "
            "bad UInt32, changed UInt32, unstable UInt32"
        ),
        # compare.sh emits times_speedup as a display string:
        #   "-N.NNNx" => speedup, the magnitude is the times_speedup factor
        #   "+N.NNNx" => slowdown, the magnitude is 1 / times_speedup
        # Recover a signed Float64 so the UI can sort numerically.
        "select_exprs": [
            "test",
            (
                "multiIf("
                "startsWith(times_speedup_str, '-'), "
                "toFloat64OrZero(substring(times_speedup_str, 2, length(times_speedup_str) - 2)), "
                "startsWith(times_speedup_str, '+'), "
                "1.0 / nullIf(toFloat64OrZero(substring(times_speedup_str, 2, length(times_speedup_str) - 2)), 0), "
                "1.0) AS times_speedup"
            ),
            "queries",
            "bad",
            "changed",
            "unstable",
        ],
        "where": "test != 'Total'",
    },
    {
        "table": PARTIAL_QUERIES_TABLE,
        "source": f"{perf_wd}/report/partial-queries-report.tsv",
        "table_columns": [
            "test",
            "query_index",
            "query_display_name",
            "median_sec",
            "relative_time_stddev",
        ],
        # compare.sh column order is: time (median), rel_stddev, test, query_index, display
        "input_schema": (
            "median_sec Float64, relative_time_stddev Float64, "
            "test String, query_index Int32, query_display_name String"
        ),
        "select_exprs": [
            "test",
            "query_index",
            "query_display_name",
            "median_sec",
            "relative_time_stddev",
        ],
    },
    {
        "table": SKIPPED_TESTS_TABLE,
        "source": f"{perf_wd}/analyze/skipped-tests.tsv",
        "table_columns": ["test", "reason"],
        "input_schema": "test String, reason String",
        "select_exprs": ["test", "reason"],
    },
    {
        "table": RUN_ERRORS_TABLE,
        "source": f"{perf_wd}/run-errors.tsv",
        "table_columns": ["test", "error"],
        "input_schema": "test String, error String",
        "select_exprs": ["test", "error"],
    },
    {
        "table": RUN_ERRORS_TABLE,
        "source": f"{perf_wd}/run-warnings.tsv",
        "table_columns": ["test", "error"],
        "input_schema": "warning String",
        "select_exprs": [f"'{RUN_WARNING_TEST}'", "warning"],
    },
    {
        "table": METRIC_CHANGES_TABLE,
        "source": f"{perf_wd}/metrics/changes.tsv",
        "table_columns": [
            "metric",
            "old_median",
            "new_median",
            "diff",
            "times_diff",
        ],
        "input_schema": (
            "metric String, old_median Float64, new_median Float64, "
            "diff Float64, times_diff Float64"
        ),
        "select_exprs": [
            "metric",
            "old_median",
            "new_median",
            "diff",
            "times_diff",
        ],
    },
]

INSERT_FLAMEGRAPH_STACKS = """\
INSERT INTO {FLAMEGRAPH_STACKS_TABLE}
(
""" + ",\n".join("    " + c for c in COMMON_META_COLUMNS) + """,
    test,
    query_index,
    query_display_name,
    side,
    trace_type,
    stack,
    samples
)
SELECT
""" + COMMON_META_SELECT + """,
    test,
    query_index,
    query_display_name,
    side,
    trace_type,
    stack,
    samples
FROM input(
    'test String, query_index Int32, query_display_name String,
     side String, trace_type String, stack String, samples UInt64'
) FORMAT TSV"""

# clickhouse-local query that merges report/stacks.left.tsv and
# report/stacks.right.tsv into a single upload-ready TSV with an explicit
# `side` column.
BUILD_FLAMEGRAPH_UPLOAD_QUERY = """
create table flamegraph_stacks_upload engine File(TSV, 'analyze/ch-uploads/flamegraph-stacks.tsv') as
select test, query_index, query_display_name, side, trace_type, stack, samples
from (
    select test, query_index, query_display_name,
        'baseline' as side, trace_type,
        readable_trace as stack, c as samples
    from file('report/stacks.left.tsv', TSV,
        'test String, query_index Int32, trace_type String, query_display_name String, readable_trace String, c UInt64')
    union all
    select test, query_index, query_display_name,
        'candidate' as side, trace_type,
        readable_trace as stack, c as samples
    from file('report/stacks.right.tsv', TSV,
        'test String, query_index Int32, trace_type String, query_display_name String, readable_trace String, c UInt64')
)
"""

INSERT_RAW_QUERY_METRICS_DATA = """\
INSERT INTO {RAW_QUERY_METRICS_TABLE}
(
    event_date,
    check_start_time,
    pr_number,
    old_sha,
    new_sha,
    arch,
    baseline_kind,
    workflow_name,
    base_branch,
    report_url,
    instance_type,
    instance_id,
    test,
    query_index,
    query_display_name,
    side,
    query_id,
    metric_name,
    metric_value
)
SELECT
    '{EVENT_DATE}' AS event_date,
    '{CHECK_START_TIME}' AS check_start_time,
    {PR_NUMBER} AS pr_number,
    '{REF_SHA}' AS old_sha,
    '{CUR_SHA}' AS new_sha,
    '{ARCH}' AS arch,
    '{BASELINE_KIND}' AS baseline_kind,
    '{WORKFLOW_NAME}' AS workflow_name,
    '{BASE_BRANCH}' AS base_branch,
    '{REPORT_URL}' AS report_url,
    '{INSTANCE_TYPE}' AS instance_type,
    '{INSTANCE_ID}' AS instance_id,
    test,
    query_index,
    query_display_name,
    if(version = 0, 'baseline', 'candidate') AS side,
    query_id,
    metric_name,
    metric_value
FROM input(
    'test String,
     query_index Int32,
     query_display_name String,
     metric_name String,
     version UInt8,
     query_id String,
     metric_value Float64'
) FORMAT TSV"""

BUILD_RAW_QUERY_METRICS_QUERY = """\
create view query_display_names as
    select *
    from file('analyze/query-display-names.tsv', TSV,
        'test text, query_index int, query_display_name text');

create table raw_query_metrics_tsv engine File(TSV, 'analyze/raw-query-metrics-upload.tsv')
as select
    denorm.test,
    denorm.query_index,
    ifNull(query_display_names.query_display_name, '') as query_display_name,
    denorm.metric_name,
    denorm.version,
    denorm.query_id,
    denorm.metric_value
from file('analyze/query-run-metrics-denorm.tsv', TSV,
    'test text, query_index int, metric_name text, version UInt8, query_id text, metric_value float') denorm
left join query_display_names using (test, query_index)
order by denorm.test, denorm.query_index, denorm.metric_name, denorm.version, denorm.query_id
"""

# Precision is going to be 1.5 times worse for PRs, because we run the queries
# less times. How do I know it? I ran this:
# SELECT quantilesExact(0., 0.1, 0.5, 0.75, 0.95, 1.)(p / m)
# FROM
# (
#     SELECT
#         quantileIf(0.95)(stat_threshold, pr_number = 0) AS m,
#         quantileIf(0.95)(stat_threshold, (pr_number != 0) AND (abs(diff) < stat_threshold)) AS p
#     FROM query_metrics_v2
#     WHERE (event_date > (today() - toIntervalMonth(1))) AND (metric = 'client_time')
#     GROUP BY
#         test,
#         query_index,
#         query_display_name
#     HAVING count(*) > 100
# )
#
# The file can be empty if the server is inaccessible, so we can't use
# TSVWithNamesAndTypes.


class JobStages(metaclass=MetaClasses.WithIter):
    INSTALL_CLICKHOUSE = "install"
    INSTALL_CLICKHOUSE_REFERENCE = "install_reference"
    DOWNLOAD_DATASETS = "download"
    CONFIGURE = "configure"
    RESTART = "restart"
    TEST = "queries"
    EXPORT_LOGS = "export_logs"
    REPORT = "report"
    # TODO: stage implement code from the old script as is - refactor and remove
    CHECK_RESULTS = "check_results"


def escape_sql_string(value):
    if value is None:
        return ""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\n", "\\n")
    )


# The Iceberg configuration (`iceberg_local` / `iceberg_s3` in `--test-options`):
# `perf.py --table-engine` creates the MergeTree tables of the tests as Iceberg
# tables. Set once in `main`.
TABLE_ENGINE = None
TABLE_ENGINES = ("iceberg_local", "iceberg_s3")


def get_results_arch():
    """The `arch` of the uploaded rows. The CIDB tables of the performance
    comparison and the dashboard filters have no column for the job, so the rows
    of the Iceberg configuration carry it in `arch` (`arm_iceberg_local`), and
    neither history nor the dashboard gate of the MergeTree jobs reads them."""
    return f"{get_perf_arch()}_{TABLE_ENGINE}" if TABLE_ENGINE else get_perf_arch()


def get_perf_arch():
    if Utils.is_arm():
        return "arm"
    if Utils.is_amd():
        return "amd"
    Utils.raise_with_error("Unknown processor architecture")


def cpu_pinning_enabled():
    """Pinning requires Linux (taskset, sysfs topology, sched_getaffinity),
    not just the CPU family: a local x86_64 macOS run must not get a taskset
    prefix it cannot execute."""
    return Utils.is_amd() and os.uname().sysname == "Linux"


def get_physical_core_cpu_list():
    """Return a taskset -c CPU list with one hyperthread per physical core.

    On the x86_64 perf runner (m7i.4xlarge: 8 physical cores x 2 hyperthreads)
    both measured servers are pinned to this list so that query threads never
    end up sharing a hyperthread sibling with each other depending on scheduler
    mood - a top suspect for the amd-vs-arm A/A noise gap (0.51% vs 0.42%).

    Parses /sys/devices/system/cpu/cpu*/topology/thread_siblings_list, keeps
    the first ALLOWED sibling of each unique pair (intersected with the
    process affinity mask), and falls back to all allowed cpus if the sysfs
    topology is unavailable. Only call at runtime on the Linux CI host (there
    is no /sys on macOS) - never at import time.

    Must stay in sync with pinned_cpu_list in ci/jobs/scripts/perf/compare.sh
    (the server restart path used by the standalone flows and the
    confirm-changes rerun).
    """
    # Sysfs exposes the HOST topology: on a cpuset-limited run the process may
    # only be allowed a subset of it, and taskset with a disallowed CPU fails
    # to start the servers. Pick, per physical core, the first sibling the
    # process is actually allowed to run on.
    getaffinity = getattr(os, "sched_getaffinity", None)
    try:
        allowed = getaffinity(0) if getaffinity else None
    except OSError:
        allowed = None
    cores = {}
    # Per-file tolerance, matching the compare.sh copy: one unreadable or
    # malformed sibling file must not discard the rest of the topology, or
    # the two pinners could pin the main run and the confirm rerun to
    # different CPU sets.
    for path in Path("/sys/devices/system/cpu").glob(
        "cpu[0-9]*/topology/thread_siblings_list"
    ):
        # Formats seen in the wild: "0,8", "0-1", "0" (no SMT).
        try:
            siblings = [
                int(s) for s in re.split(r"[,-]", path.read_text().strip()) if s
            ]
        except (OSError, ValueError):
            continue
        usable = [c for c in siblings if allowed is None or c in allowed]
        if usable:
            cores[min(siblings)] = min(usable)
    cpus = set(cores.values())
    if not cpus:
        # Without topology, halving would be a guess that drops real cores on
        # non-SMT hosts and on masks that already expose one sibling per core
        # (e.g. Cpus_allowed_list: 1,3). Keep every allowed CPU instead: the
        # degraded mode allows hyperthread sharing (the pre-pinning behavior)
        # but never skews measurements by idling half the cores.
        print(
            "WARNING: could not parse cpu topology from sysfs; using all "
            "allowed cpus (sibling pairs unknown, hyperthread sharing possible)"
        )
        if allowed:
            cpus = set(allowed)
        else:
            cpus = set(range(os.cpu_count() or 2))
    return ",".join(str(cpu) for cpu in sorted(cpus))


# users.d override applied only on x86_64, where both servers are pinned with
# taskset to one hyperthread per physical core (see get_physical_core_cpu_list).
# The static default (max_threads=12, tests/performance/scripts/config/users.d/
# perf-comparison-tweaks-users.xml) is kept for arm (m8g.4xlarge: 16 real
# cores). The zzz- prefix makes this file sort after (and thus override) the
# static users.d files. Standalone compare.sh entrypoints write the same
# override in write_max_threads_override (keep the two in sync).
MAX_THREADS_OVERRIDE_FILE = "zzz-cpu-pinning-max-threads.xml"
MAX_THREADS_OVERRIDE_XML = """\
<!--
    Written by ci/jobs/performance_tests.py at job setup, x86_64 only (arm
    keeps max_threads=12 from perf-comparison-tweaks-users.xml).

    Both servers are pinned with taskset to one hyperthread per physical core
    and max_threads is set to the size of that CPU set (e.g. 8 on
    m7i.4xlarge: 8 physical cores x 2 hyperthreads), one query thread per
    pinned CPU, so whether two threads share a hyperthread sibling no longer
    depends on the scheduler (measured A/A noise: amd 0.51% vs arm 0.42%).
-->
<clickhouse>
    <profiles>
        <default>
            <max_threads>{max_threads}</max_threads>
        </default>
    </profiles>
</clickhouse>
"""


def write_max_threads_override():
    """Write the x86_64 max_threads override into both servers' users.d.

    max_threads is derived from the pinned CPU list, so the one-thread-per-
    pinned-CPU invariant holds on any runner shape (smaller/larger/non-SMT
    x86 hosts), not just the current m7i.4xlarge.
    """
    if not cpu_pinning_enabled():
        print("CPU pinning disabled (needs Linux x86_64) - keeping the static max_threads")
        # Reused workspaces (mkdir -p / cp -r) may carry an override from an
        # earlier x86_64 run; remove it so the static value actually applies.
        for config_dir in (perf_left_config, perf_right_config):
            stale = Path(config_dir) / "users.d" / MAX_THREADS_OVERRIDE_FILE
            if stale.exists():
                print(f"Removing stale max_threads override [{stale}]")
                stale.unlink()
        return True
    max_threads = len(get_physical_core_cpu_list().split(","))
    for config_dir in (perf_left_config, perf_right_config):
        target = Path(config_dir) / "users.d" / MAX_THREADS_OVERRIDE_FILE
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(MAX_THREADS_OVERRIDE_XML.format(max_threads=max_threads))
        print(f"Wrote max_threads={max_threads} override to [{target}]")
    return True


ICEBERG_PROFILE_OVERRIDE_FILE = "zzz-perf-iceberg.xml"


def write_iceberg_profile_override():
    """The settings of `iceberg_engine.SETTINGS` in the default profile of both
    servers. `perf.py` sets them for its own statements, but a dropped table
    deletes its data later, in the background, with the default profile."""
    for config_dir in (perf_left_config, perf_right_config):
        target = Path(config_dir) / "users.d" / ICEBERG_PROFILE_OVERRIDE_FILE
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            "<!-- Written by ci/jobs/performance_tests.py for the Iceberg configuration of the performance tests. -->\n"
            "<clickhouse>\n    <profiles>\n        <default>\n"
            "            <allow_insert_into_iceberg>1</allow_insert_into_iceberg>\n"
            "            <allow_experimental_iceberg_compaction>1</allow_experimental_iceberg_compaction>\n"
            "            <iceberg_delete_data_on_drop>1</iceberg_delete_data_on_drop>\n"
            "        </default>\n    </profiles>\n</clickhouse>\n"
        )
        print(f"Wrote the Iceberg profile override to [{target}]")
    return True


def build_perf_query_history_link(test_name, check_name):
    """Build a ClickHouse Play link showing performance history for a query on master."""
    table = Settings.CI_DB_TABLE_NAME or "checks"
    tn = (test_name or "").replace("'", "''")
    cn = (check_name or "").replace("'", "''")
    query = f"""\
SELECT
    check_start_time,
    commit_sha AS commit,
    test_name AS test,
    test_duration_ms AS ms,
    report_url
FROM {table}
WHERE pull_request_number = 0
    AND check_name LIKE '{cn}'
    AND (check_name LIKE '%iceberg%') = {'1' if 'iceberg' in cn else '0'}
    AND check_start_time >= now() - INTERVAL 14 DAY
    AND test_name = '{tn}'
ORDER BY test, check_start_time
"""
    base = Settings.CI_DB_READ_URL or ""
    user = Settings.CI_DB_READ_USER or ""
    if user:
        sep = "&" if "?" in base else "?"
        base = f"{base}/play{sep}user={urllib.parse.quote(user, safe='')}&run=1"
    return f"{base}#{Utils.to_base64(query)}"


def build_check_results_children(tests_result, check_name_pattern):
    """Per-query rows for "Check Results": one row per slower/unstable query.

    Rows carry compare.sh's verdict, which the report renderer classifies
    natively. They cannot affect the job status: the caller passes "Check
    Results" an explicit status, and `Result.create_from` aggregates children
    only when no status is given.
    """
    # compare.sh emits a row per side, but a truncated ci-checks.tsv can leave a
    # query with either side alone, so group by query name and represent each
    # group by its candidate side when it survived.
    side_priority = {"::new": 0, "": 1, "::old": 2}
    chosen = {}
    for tr in tests_result.results:
        if tr.status not in ("slower", "unstable"):
            continue
        side = next((s for s in ("::new", "::old") if tr.name.endswith(s)), "")
        base = tr.name[: len(tr.name) - len(side)]
        previous = chosen.get(base)
        if previous is None or side_priority[side] < side_priority[previous[0]]:
            chosen[base] = (side, tr)

    children = []
    for base, (_, tr) in chosen.items():
        sub = Result(name=base, status=tr.status, duration=tr.duration)
        sub.set_label(
            "query history",
            # The represented row's own name: CIDB's test_name keeps the side
            # suffix, and the link filters on an exact match.
            link=build_perf_query_history_link(tr.name, check_name_pattern),
            hint="Performance history for this query on master",
        )
        children.append(sub)
    return children


def get_insert_metadata(info, compare_against_release):
    return {
        "ARCH": escape_sql_string(get_results_arch()),
        "BASELINE_KIND": "release_base" if compare_against_release else "master_head",
        "WORKFLOW_NAME": escape_sql_string(info.workflow_name),
        "BASE_BRANCH": escape_sql_string(info.base_branch),
        "REPORT_URL": escape_sql_string(info.get_job_report_url()),
        "INSTANCE_TYPE": escape_sql_string(info.instance_type),
        "INSTANCE_ID": escape_sql_string(info.instance_id),
    }


def build_raw_query_metrics_tsv():
    Path(raw_query_metrics_path).unlink(missing_ok=True)
    result = subprocess.run(
        ["clickhouse-local", "--query", BUILD_RAW_QUERY_METRICS_QUERY, *REPORT_LOCAL_QUERY_SETTINGS, *REPORT_LOCAL_SERVER_SETTINGS],
        cwd=perf_wd,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr)
    if result.returncode != 0:
        print(
            f"WARNING: Failed to build raw query metrics TSV with exit code [{result.returncode}]"
        )
        return False
    if not Path(raw_query_metrics_path).is_file():
        print(f"WARNING: Raw query metrics TSV [{raw_query_metrics_path}] was not created")
        return False
    return True


def build_flamegraph_upload_tsv():
    """Merge report/stacks.{left,right}.tsv into analyze/ch-uploads/flamegraph-stacks.tsv.

    Returns False (and logs a warning) if either input file is missing or
    clickhouse-local fails, so the caller can skip the upload.
    """
    left_stacks = Path(perf_wd) / "report/stacks.left.tsv"
    right_stacks = Path(perf_wd) / "report/stacks.right.tsv"
    if not left_stacks.is_file() or not right_stacks.is_file():
        print(
            f"WARNING: flamegraph stacks inputs missing "
            f"(left={left_stacks.is_file()}, right={right_stacks.is_file()}), "
            f"skipping flamegraph upload"
        )
        return False

    Path(ch_uploads_dir).mkdir(parents=True, exist_ok=True)
    Path(flamegraph_upload_path).unlink(missing_ok=True)
    result = subprocess.run(
        ["clickhouse-local", "--query", BUILD_FLAMEGRAPH_UPLOAD_QUERY, *REPORT_LOCAL_QUERY_SETTINGS, *REPORT_LOCAL_SERVER_SETTINGS],
        cwd=perf_wd,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr)
    if result.returncode != 0:
        print(
            f"WARNING: Failed to build flamegraph stacks TSV with exit code [{result.returncode}]"
        )
        return False
    if not Path(flamegraph_upload_path).is_file():
        print(
            f"WARNING: Flamegraph stacks TSV [{flamegraph_upload_path}] was not created"
        )
        return False
    return True


# The CIDB `DateTime` and `Date` columns are UTC, while the job runs with the
# local time zone of the test image (`TZ=Europe/Amsterdam` in `test-base`).
# Local time would put rows of a run after 22:00 UTC on the next day, and the
# performance dashboard lists runs only up to the current UTC date, so every
# timestamp written to CIDB goes through these helpers.
def utc_now():
    return datetime.now(timezone.utc)


def format_utc_date_time(value):
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def get_check_start_time():
    """Return the perf check start time in UTC (`YYYY-MM-DD hh:mm:ss`).

    Uses the CHPC_CHECK_START_TIMESTAMP env var when available so that every
    batch of the same job lines up on the same timestamp (same "data point"
    in history charts). Falls back to now() for manual runs.
    """
    check_start_timestamp = os.environ.get("CHPC_CHECK_START_TIMESTAMP", "")
    if check_start_timestamp:
        return format_utc_date_time(
            datetime.fromtimestamp(int(check_start_timestamp), timezone.utc)
        )
    return format_utc_date_time(utc_now())


# --- Export of the system logs to the CI Logs cluster ----------------------
# Both servers export their `system.*_log` tables the way every other check
# does it: a materialized view per log table pushes the rows into a
# `Distributed` table, which sends them to the CI Logs cluster in the
# background (see ci/jobs/scripts/log_export.py). The only difference is that
# the sends are held back while the queries are measured - writing the rows
# into the local files of the `Distributed` tables is cheap, sending them over
# the network is not - and everything accumulated is sent after the last test,
# see export_system_logs below.
#
# Both servers write into the same destination tables and the extra columns
# have no field for the server, so the two are told apart by a suffix in
# `check_name`: '<job name> (left)' is the reference build and
# '<job name> (right)' is the patched one.

# `system.build_options` reports the full git hash of the build; it is empty
# only for a build made without git information available (cmake/git.cmake).
GIT_HASH_RE = re.compile(r"[0-9a-f]{7,40}")


def get_server_commit_sha(server):
    """The commit of the build a server runs, or an empty string if it cannot
    be read."""
    sha = (
        server.ask("SELECT value FROM system.build_options WHERE name = 'GIT_HASH'")
        or ""
    ).strip()
    return sha if GIT_HASH_RE.fullmatch(sha) else ""


def local_command(binary):
    """`clickhouse local` of `binary`, independent of `HOME`.

    Without `--tmp`, a build that has the option uses the persistent default
    directory in the home, so a locked or broken directory there would fail the
    probe. The reference build can be older than the option and rejects it as
    an unrecognized argument, but it already uses a unique temporary directory,
    so `--tmp` is passed only to a binary that lists it in `--help` (like
    `shell_env_for` in tests/performance/scripts/perf.py).
    """
    local_help = subprocess.run(
        [binary, "local", "--help"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    tmp_option = " --tmp" if re.search(r"^\s*--tmp\s", local_help, re.MULTILINE) else ""
    return f"{binary} local{tmp_option}"


def get_binary_commit_sha(binary):
    # A downloaded binary may lack the executable bit.
    os.chmod(binary, 0o755)
    sha = Shell.get_output_or_raise(
        f"{local_command(binary)} -q \"SELECT value FROM system.build_options WHERE name='GIT_HASH'\""
    )
    assert GIT_HASH_RE.fullmatch(sha), f"no GIT_HASH in [{binary}]: [{sha}]"
    return sha


def get_binary_link_flags(binary):
    # A downloaded binary may lack the executable bit.
    os.chmod(binary, 0o755)
    return Shell.get_output_or_raise(
        f"{local_command(binary)} -q \"SELECT value FROM system.build_options WHERE name='LINK_FLAGS'\""
    )


def write_ci_logs_sender_user(config_dir, binary):
    """Write the `ci_logs_sender` user, which the export views run as, into a
    server's users.d - without the settings that build does not know.

    A setting a build does not know is not ignored in a profile: the server
    refuses to start with `Setting ... is neither a builtin setting nor ...`.
    The reference server runs an older build, so the first setting added to the
    shared file would otherwise take the whole check down with it (the same
    reason the job strips new settings from `keeper_port.xml`).
    """
    known_settings = set(
        Shell.get_output(
            f'{local_command(binary)} --query "SELECT name FROM system.settings"', strict=True
        ).split()
    )
    config = yaml.safe_load(Path(log_export.CI_LOGS_SENDER_USER_CONFIG).read_text())
    profile = config["profiles"]["ci_logs_sender"]
    constraints = profile.get("constraints", {})
    unknown = sorted(
        {
            name
            for name in list(profile) + list(constraints)
            if name != "constraints" and name not in known_settings
        }
    )
    if unknown:
        print(
            f"WARNING: The build of [{binary}] does not know {unknown} - "
            "dropping them from the ci_logs_sender profile"
        )
        for name in unknown:
            profile.pop(name, None)
            constraints.pop(name, None)
    target = Path(config_dir) / "users.d" / "ci_logs_sender.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        f"# Generated from {log_export.CI_LOGS_SENDER_USER_CONFIG}\n"
        + yaml.dump(config, default_flow_style=False)
    )
    return True


def create_log_export_configs():
    """Add the CI Logs cluster, and the user the export views run as, to the
    config of both servers. Must run before they are started."""
    if Info().is_local_run:
        print("Local run - the system logs will not be exported")
        return True
    try:
        host, password = log_export.get_credentials()
    except Exception:
        # Best effort: a job that cannot export its system logs still runs.
        traceback.print_exc()
        return True
    for config_dir, binary in (
        (perf_left_config, f"{perf_left}/clickhouse"),
        (perf_right_config, f"{perf_right}/clickhouse"),
    ):
        # Per server: the export of the one whose config cannot be written is
        # the only one lost. The reference server runs an older build, and it
        # is the one whose `system.settings` probe can fail; the patched server
        # is the side the check reports on, and it keeps its export.
        try:
            log_export.create_config(config_dir, host, password)
            write_ci_logs_sender_user(config_dir, binary)
        except Exception:
            traceback.print_exc()
            print(
                f"WARNING: Failed to configure the log export of the server in "
                f"[{config_dir}], its system logs will not be exported"
            )
    return True


# The servers whose export is up with the sends held back; `flush_log_export`
# serves these only.
HELD_LOG_EXPORT = []


def start_log_export(servers, nightly=False):
    """Create the export views on both servers and hold the sends back until
    the tests are over (a nightly run releases them between the tests).

    The reference server is skipped when the commit of its build cannot be
    read: `commit_sha` is what attributes its rows to a build, and the rows
    would be of no use in the CI Logs cluster without it.

    A server whose export cannot be held back has it torn down instead: the
    export costs this job its logs when it fails, never its measurements.
    """
    info = Info()
    try:
        host, password = log_export.get_credentials()
    except Exception:
        traceback.print_exc()
        print("WARNING: No CI Logs cluster credentials, the system logs will not be exported")
        return True
    check_start_time = int(os.environ["CHPC_CHECK_START_TIMESTAMP"])
    for node_name, server in servers:
        # The patched server runs the build of the commit this check reports
        # for, like every other check; the reference server runs an older
        # build and names its own commit. A nightly run tests a binary that
        # is not the trigger commit, so both name their own.
        if server.is_left or nightly:
            commit_sha = get_server_commit_sha(server)
            if not commit_sha:
                print(
                    f"WARNING: Cannot read the build commit of the [{node_name}] server, "
                    "its system logs will not be exported"
                )
                continue
        else:
            commit_sha = info.sha
        try:
            if not log_export.start(
                check_start_time,
                host=host,
                password=password,
                port=server.port,
                check_name_suffix=f" ({node_name})",
                commit_sha=commit_sha,
            ):
                print(
                    f"WARNING: Failed to set up the system log export on the [{node_name}] server"
                )
                continue
            # After the setup, which is what creates the tables the sends are
            # stopped for.
            if not log_export.stop_distributed_sends(server.port):
                # Fail closed. The measured numbers are what this job is for,
                # the logs are a by-product: an export that cannot be held
                # back has to go, or it would ship rows over the network while
                # the queries are measured.
                print(
                    f"WARNING: Cannot hold back the log export of the [{node_name}] server "
                    "for the measured window - tearing the export down, "
                    "this server will not export its system logs"
                )
                log_export.stop(server.port)
            else:
                HELD_LOG_EXPORT.append((node_name, server))
        except Exception:
            traceback.print_exc()
            # The same, for a failure raised rather than reported: whatever the
            # export is in the middle of, it must not outlive this stage.
            try:
                log_export.stop(server.port)
            except Exception:
                traceback.print_exc()
    return True


def flush_log_export(servers):
    """Between two tests of a nightly run: send the rows held back so far and
    hold the sends back again, so that no flush carries hours of logs.

    Fails closed like `start_log_export`: a server that cannot hold the sends
    back again loses its export, never a measurement.
    """
    for node_name, server in list(HELD_LOG_EXPORT):
        try:
            if log_export.flush_held_rows(server.port):
                continue
            print(
                f"WARNING: Cannot hold back the log export of the [{node_name}] server "
                "again - tearing the export down"
            )
        except Exception:
            traceback.print_exc()
        HELD_LOG_EXPORT.remove((node_name, server))
        try:
            log_export.stop(server.port)
        except Exception:
            traceback.print_exc()


def export_system_logs(servers, deadline=None):
    """Send what the servers accumulated while the tests were running to the
    CI Logs cluster, and drop the export views.

    Best effort throughout: the measurements are over by now, and a server
    whose export was torn down in `start_log_export` has nothing left to send.
    The `SYSTEM FLUSH DISTRIBUTED` of `log_export.stop` sends the accumulated
    files whatever came of the `START` above (`processFiles(force = true)` does
    not consult the send lock), so the rows are not lost if it did not take.
    With a `deadline`, the servers still to export share the time left, and the
    sends are not started.
    """
    for i, (node_name, server) in enumerate(servers):
        print(f"Export the system logs of the [{node_name}] server")
        try:
            if deadline is None:
                log_export.start_distributed_sends(server.port)
                log_export.stop(server.port)
            else:
                now = time.monotonic()
                log_export.stop(server.port, deadline=now + (deadline - now) / (len(servers) - i))
        except Exception:
            traceback.print_exc()
    return True


class CIDBUnavailableReason(str):
    """An upload failure reason: CIDB did not answer until the deadline."""


def job_end(info):
    """Until when the dashboard confirmation may run so that the job ends before its timeout; the uploads
    and the gate too, unless the job is already late (`upload_budget`)."""
    config = info.job_config
    timeout = config.get("timeout") if isinstance(config, Mapping) else getattr(config, "timeout", None)
    if not isinstance(timeout, (int, float)) or timeout <= 0:
        raise RuntimeError(f"Cannot bound the dashboard wait: job timeout is [{timeout!r}]")
    return JOB_START + timeout - JOB_END_RESERVE_SEC


def upload_budget(end):
    """Seconds the uploads may take from now: `DASHBOARD_INGEST_TIMEOUT_SEC`, cut to what is left
    before `end` (None: no cut), but at least `DASHBOARD_MIN_UPLOAD_SEC`."""
    if end is None:
        return DASHBOARD_INGEST_TIMEOUT_SEC
    return min(DASHBOARD_INGEST_TIMEOUT_SEC, max(DASHBOARD_MIN_UPLOAD_SEC, end - time.monotonic()))


class NotAttemptedReason(str):
    """An upload failure reason: the deadline had passed before the first attempt."""


def insert_into_cidb(cidb, info, table, query, data, deadline, token_key=None):
    """Run a REPORT-stage INSERT into `table`. Returns None on success and the
    reason of the failure otherwise.

    With a `deadline` no attempt starts after it, and an upload in
    `DASHBOARD_INPUT_TABLES` that CIDB failed without rejecting it
    (`last_rejected`) is retried while another attempt fits. Every attempt
    carries the same `insert_deduplication_token`, so the server drops a
    resent block that an attempt abandoned by the client did commit.
    `token_key` tells apart several uploads into the same table."""
    token = f"{info.pr_number}/{info.sha}/{info.job_name}/{get_check_start_time()}/{token_key or table}"
    settings = {"insert_deduplication_token": token}
    if deadline is None:
        if cidb.do_insert_query(
            query=query,
            data=data,
            timeout=Settings.CI_DB_INSERT_TIMEOUT_SEC,
            retries=3,
            settings=settings,
        ):
            return None
        return cidb.last_error
    error = None
    hard_error = None
    while (remaining := deadline - time.monotonic()) > 0:
        if cidb.do_insert_query(
            query=query,
            data=data,
            timeout=max(1, min(Settings.CI_DB_INSERT_TIMEOUT_SEC, remaining)),
            settings=settings,
        ):
            return None
        error = cidb.last_error
        if cidb.last_rejected:
            return f"rejected: {error}"
        if table not in DASHBOARD_INPUT_TABLES:
            return error
        if not cidb.last_unavailable and hard_error is None:
            hard_error = error
        pause = min(
            CIDB_UPLOAD_RETRY_INTERVAL_SEC,
            deadline - time.monotonic() - Settings.CI_DB_INSERT_TIMEOUT_SEC,
        )
        if pause <= 0:
            break
        print(f"WARNING: insert into [{table}] failed, retrying in {pause:.0f}s")
        time.sleep(pause)
    if error is None:
        return NotAttemptedReason("not attempted, the upload budget was spent")
    reason = f"the upload budget was spent, last error: {error}"
    if hard_error is None:
        return CIDBUnavailableReason(reason)
    return reason if hard_error == error else f"{reason}, earlier error: {hard_error}"


def split_into_chunks(data, rows):
    """Split TSV `data` into pieces of at most `rows` lines."""
    lines = data.splitlines(keepends=True)
    return ["".join(lines[i : i + rows]) for i in range(0, len(lines), rows)]


# The job writes this manifest of CIDB uploads for the `perf_cidb_upload_hook`
# post-hook to replay on the host. The job container has no AWS access to resolve
# the CIDB write secret; the host does. Each descriptor carries the formatted
# INSERT query and the path of the TSV the job already built with `clickhouse-local`.
# The dashboard gate sends the shard's measurements to the dashboard directly, so
# these uploads no longer gate the shard and running them after the job is enough.
CIDB_UPLOAD_MANIFEST = f"{temp_dir}/cidb_upload_manifest.json"

# Budget for the post-hook's CIDB uploads. The uploads no longer gate the shard,
# so this only bounds the retries of a transient CIDB failure.
CIDB_UPLOAD_POSTHOOK_BUDGET_SEC = 1200


def _append_upload(uploads, table, query, data_file, chunk, token_key):
    """Record one CIDB upload in the manifest if its data file has content."""
    path = Path(data_file)
    if not path.is_file():
        print(f"Skipping [{table}] upload: [{data_file}] not found")
        return
    if path.stat().st_size == 0:
        print(f"Skipping [{table}] upload: [{data_file}] is empty")
        return
    uploads.append(
        {
            "table": table,
            "query": query,
            "data_file": str(path),
            "chunk": chunk,
            "token_key": token_key,
        }
    )


def prepare_cidb_uploads(info, reference_sha, tested_sha, compare_against_release, nightly):
    """Build the upload TSVs with `clickhouse-local` (available only in the job
    container) and write the manifest the `perf_cidb_upload_hook` post-hook
    replays into CIDB on the host.

    Returns the number of uploads recorded. Best effort: a TSV that fails to
    build is left out. The raw-metrics TSV is also what the dashboard gate reads,
    so it is built here, before the gate runs."""
    uploads = []
    insert_metadata = get_insert_metadata(info, compare_against_release)
    check_start_time = get_check_start_time()
    event_date = utc_now().date().isoformat()

    if build_raw_query_metrics_tsv():
        query = INSERT_RAW_QUERY_METRICS_DATA.format(
            RAW_QUERY_METRICS_TABLE=RAW_QUERY_METRICS_TABLE,
            EVENT_DATE=event_date,
            CHECK_START_TIME=check_start_time,
            PR_NUMBER=info.pr_number,
            REF_SHA=escape_sql_string(reference_sha),
            CUR_SHA=escape_sql_string(tested_sha),
            **insert_metadata,
        )
        _append_upload(
            uploads,
            RAW_QUERY_METRICS_TABLE,
            query,
            raw_query_metrics_path,
            chunk=nightly,
            token_key=RAW_QUERY_METRICS_TABLE if nightly else None,
        )
    else:
        print("WARNING: Failed to prepare raw query metrics TSV")

    if not compare_against_release:
        now = utc_now()
        query = INSERT_HISTORICAL_DATA.format(
            EVENT_DATE=now.date().isoformat(),
            EVENT_DATE_TIME=format_utc_date_time(now),
            PR_NUMBER=info.pr_number,
            REF_SHA=escape_sql_string(reference_sha),
            CUR_SHA=escape_sql_string(tested_sha),
            **insert_metadata,
        )
        _append_upload(
            uploads,
            HISTORICAL_DATA_TABLE,
            query,
            f"{perf_wd}/report/all-query-metrics.tsv",
            chunk=False,
            token_key=None,
        )

    for cfg in REPORT_UPLOADS:
        query_template = _make_insert_query(
            table=cfg["table"],
            table_columns=cfg["table_columns"],
            input_schema=cfg["input_schema"],
            select_exprs=cfg["select_exprs"],
            where=cfg.get("where"),
        )
        query = query_template.format(
            EVENT_DATE=event_date,
            CHECK_START_TIME=check_start_time,
            PR_NUMBER=info.pr_number,
            REF_SHA=escape_sql_string(reference_sha),
            CUR_SHA=escape_sql_string(tested_sha),
            **insert_metadata,
        )
        _append_upload(
            uploads,
            cfg["table"],
            query,
            cfg["source"],
            chunk=False,
            token_key=f"{cfg['table']}/{Path(cfg['source']).name}",
        )

    if build_flamegraph_upload_tsv():
        query = INSERT_FLAMEGRAPH_STACKS.format(
            FLAMEGRAPH_STACKS_TABLE=FLAMEGRAPH_STACKS_TABLE,
            EVENT_DATE=event_date,
            CHECK_START_TIME=check_start_time,
            PR_NUMBER=info.pr_number,
            REF_SHA=escape_sql_string(reference_sha),
            CUR_SHA=escape_sql_string(tested_sha),
            **insert_metadata,
        )
        _append_upload(
            uploads,
            FLAMEGRAPH_STACKS_TABLE,
            query,
            flamegraph_upload_path,
            chunk=nightly,
            token_key=FLAMEGRAPH_STACKS_TABLE if nightly else None,
        )

    # Pin the check-start timestamp for the post-hook: `insert_into_cidb` builds
    # the `insert_deduplication_token` from `get_check_start_time` on every retry,
    # and that falls back to a fresh now() when `CHPC_CHECK_START_TIMESTAMP` is
    # unset (it is not in the host post-hook env), which would give each retry a
    # different token and defeat deduplication.
    manifest = {
        "nightly": nightly,
        "check_start_timestamp": os.environ.get("CHPC_CHECK_START_TIMESTAMP", ""),
        "uploads": uploads,
    }
    Path(CIDB_UPLOAD_MANIFEST).parent.mkdir(parents=True, exist_ok=True)
    Path(CIDB_UPLOAD_MANIFEST).write_text(json.dumps(manifest))
    print(
        f"Wrote the CIDB upload manifest with [{len(uploads)}] uploads to [{CIDB_UPLOAD_MANIFEST}]"
    )
    return len(uploads)


def run_cidb_uploads_from_manifest():
    """Replay the CIDB upload manifest on the host (`perf_cidb_upload_hook`).

    Returns the list of `(table, error)` of the uploads that failed, empty on
    full success. Does nothing when the manifest is absent (the job did not reach
    the report stage, or it is a local run)."""
    manifest_path = Path(CIDB_UPLOAD_MANIFEST)
    if not manifest_path.is_file():
        print(f"No CIDB upload manifest at [{CIDB_UPLOAD_MANIFEST}] - nothing to upload")
        return []
    manifest = json.loads(manifest_path.read_text())
    uploads = manifest.get("uploads", [])
    if not uploads:
        print("The CIDB upload manifest is empty - nothing to upload")
        return []
    # Keep `get_check_start_time` (used for the dedup token) on the job's value,
    # not a fresh now() per retry - see `prepare_cidb_uploads`.
    if manifest.get("check_start_timestamp"):
        os.environ["CHPC_CHECK_START_TIMESTAMP"] = manifest["check_start_timestamp"]
    info = Info()
    cidb = CIDBCluster()
    deadline = time.monotonic() + CIDB_UPLOAD_POSTHOOK_BUDGET_SEC
    failures = []
    for upload in uploads:
        table = upload["table"]
        try:
            data = Path(upload["data_file"]).read_text(encoding="utf-8")
        except OSError as e:
            print(f"ERROR: cannot read [{upload['data_file']}] for [{table}]: {e}")
            failures.append((table, f"cannot read [{upload['data_file']}]: {e}"))
            continue
        chunks = split_into_chunks(data, CIDB_CHUNK_ROWS) if upload["chunk"] else [data]
        error = None
        for i, chunk in enumerate(chunks):
            token_key = f"{upload['token_key']}/{i}" if upload["chunk"] else upload["token_key"]
            chunk_error = insert_into_cidb(
                cidb, info, table, upload["query"], chunk, deadline, token_key=token_key
            )
            line_count = chunk.count("\n")
            if chunk_error is None:
                print(f"Inserted [{line_count}] rows into [{table}]")
            else:
                print(f"Inserted [{line_count}] rows into [{table}] - failed: {chunk_error}")
                error = error or chunk_error
        if error is not None:
            failures.append((table, error))
    return failures


def match_reference_debug_info():
    # addressToLine resolves a frame to "file:line" only where DWARF covers
    # ClickHouse code. PR builds use -g0 (DISABLE_ALL_DEBUG_SYMBOLS): the symbol
    # table remains (addressToSymbol works) but there is no line info, so the
    # patched binary symbolizes differently from the reference (master) build and
    # flamegraph tooling cannot match the frames. A ".debug_info" section is not a
    # reliable signal (Rust crates emit one even under -g0), so probe how many
    # system.stack_trace frames resolve to a line on each binary and strip the
    # reference only when the patched binary resolves far fewer. Merge-to-master
    # resolves comparably on both and is left untouched. Must match
    # compare.sh::match_reference_debug_info.
    left = Shell.get_output(f"readlink -f {perf_left}/clickhouse-server", strict=True)
    right = Shell.get_output(f"readlink -f {perf_right}/clickhouse-server", strict=True)
    probe = (
        "select countIf(addressToLine(arrayJoin(trace)) like '%:%') "
        "from system.stack_trace"
    )

    def resolved_lines(binary):
        # Running clickhouse also decompresses the self-extracting binary in place.
        out = Shell.get_output(
            f'{local_command(binary)} --allow_introspection_functions=1 --query "{probe}"'
        )
        return int(out) if out and out.strip().isdigit() else 0

    if resolved_lines(right) * 4 < resolved_lines(left):
        Shell.check(f"strip --strip-debug {left}", verbose=True)
    else:
        print("Patched binary has comparable line info, leaving reference as-is")


# Both servers start with ASLR disabled, so that they load the executable at the same address (checked in the
# Start stage). Linux only, like the CPU pinning.
NO_ASLR_PREFIX = f"setarch {os.uname().machine} -R " if os.uname().sysname == "Linux" else ""


class CHServer:
    # `tpcds_sf100`: 2.7–3 h.
    NIGHTLY_TEST_TIMEOUT_SEC = 4 * 3600
    # upstream/master
    LEFT_SERVER_PORT = 9001
    LEFT_SERVER_KEEPER_PORT = 9181
    LEFT_SERVER_KEEPER_RAFT_PORT = 9234
    LEFT_SERVER_INTERSERVER_PORT = 9009
    LEFT_SERVER_HTTP_PORT = 8123
    # patched version
    RIGHT_SERVER_PORT = 19001
    RIGHT_SERVER_KEEPER_PORT = 19181
    RIGHT_SERVER_KEEPER_RAFT_PORT = 19234
    RIGHT_SERVER_INTERSERVER_PORT = 19009
    RIGHT_SERVER_HTTP_PORT = 18123

    # lg2 of the average byte interval between jemalloc allocation samples.
    # Denser than the 512 KiB (19) default: we profile single queries in
    # isolation, so the profile needs to be dense to yield useful
    # JemallocSample flamegraphs. Must match compare.sh.
    JEMALLOC_PROFILER_SAMPLING_RATE = 16

    def __init__(self, is_left=False, nightly=False, readiness_timeout=60, binary=None, path=None):
        if is_left:
            server_port = self.LEFT_SERVER_PORT
            keeper_port = self.LEFT_SERVER_KEEPER_PORT
            raft_port = self.LEFT_SERVER_KEEPER_RAFT_PORT
            inter_server_port = self.LEFT_SERVER_INTERSERVER_PORT
            http_port = self.LEFT_SERVER_HTTP_PORT
            serever_path = f"{temp_dir}/perf_wd/left"
        else:
            server_port = self.RIGHT_SERVER_PORT
            keeper_port = self.RIGHT_SERVER_KEEPER_PORT
            raft_port = self.RIGHT_SERVER_KEEPER_RAFT_PORT
            inter_server_port = self.RIGHT_SERVER_INTERSERVER_PORT
            http_port = self.RIGHT_SERVER_HTTP_PORT
            serever_path = f"{temp_dir}/perf_wd/right"
        # The side's ports and config, with this server executable and the directory of `db`, `coordination` and the log.
        binary = binary or f"{serever_path}/clickhouse-server"
        path = path or serever_path
        log_file = f"{path}/server.log"

        self.log_fd = None
        self.readiness_timeout = readiness_timeout
        self.log_file = log_file
        self.port = server_port
        self.server_path = serever_path
        self.is_left = is_left
        self.name = "Reference" if is_left else "Patched"

        # On x86_64 pin both servers to one hyperthread per physical core (the
        # same list for both: they are measured alternately, not concurrently).
        # Together with the max_threads=8 users.d override this keeps one query
        # thread per physical core and removes scheduler-dependent hyperthread
        # sibling sharing. arm (real cores only) is unchanged.
        taskset_prefix = (
            f"taskset -c {get_physical_core_cpu_list()} "
            if cpu_pinning_enabled()
            else ""
        )

        # The perf-comparison config removes <http_port>; re-enable it on the
        # command line (a documented config override, see Server.cpp) with a
        # distinct port per server, so that shell-script tests can talk to the
        # server over HTTP.
        self.start_cmd = f"{taskset_prefix}{NO_ASLR_PREFIX}{binary} --config-file={serever_path}/config/config.xml \
            -- --path {path}/db --user_files_path {path}/db/user_files \
            --top_level_domains_path {perf_wd}/top_level_domains --tcp_port {server_port} \
            --http_port {http_port} \
            --keeper_server.tcp_port {keeper_port} --keeper_server.raft_configuration.server.port {raft_port} \
            --keeper_server.storage_path {path}/coordination --zookeeper.node.port {keeper_port} \
            --interserver_http_port {inter_server_port} \
            --jemalloc_profiler_sampling_rate {self.JEMALLOC_PROFILER_SAMPLING_RATE}"
        if is_left:
            # match_reference_debug_info may strip the reference, which changes the bytes its executable checksum covers.
            self.start_cmd += " --skip_binary_checksum_checks 1"
        # Nightly Arrow Flight tests: a ticket is freed after its `DoGet`, tickets expire after 60 s (default 600 s).
        if nightly:
            self.start_cmd += (
                f" --arrowflight_port {server_port + 4}"
                " --arrowflight.cancel_ticket_after_do_get 1 --arrowflight.tickets_lifetime_seconds 60"
            )

    def start(self):
        print(f"Starting [{self.name}] ClickHouse server")
        # Rewrite the max_threads override right before starting: praktika
        # stages can be re-entered by a fresh process whose affinity mask may
        # differ from the one CONFIGURE saw, and taskset (start_cmd) is
        # computed at construction time - the override must match it.
        # Idempotent; compare.sh::restart does the same for its flows.
        write_max_threads_override()
        print("Command: ", self.start_cmd)
        self.log_fd = open(self.log_file, "w")
        self.proc = subprocess.Popen(
            self.start_cmd,
            stderr=subprocess.STDOUT,
            stdout=self.log_fd,
            shell=True,
            start_new_session=True,
        )
        time.sleep(2)
        retcode = self.proc.poll()
        if retcode is not None:
            stdout = self.proc.stdout.read().strip() if self.proc.stdout else ""
            stderr = self.proc.stderr.read().strip() if self.proc.stderr else ""
            Utils.print_formatted_error("Failed to start ClickHouse", stdout, stderr)
            return False
        print("ClickHouse server process started -> wait ready")
        res = self.wait_ready()
        if res:
            print("ClickHouse server ready")
        else:
            print("ClickHouse server NOT ready")
        return res

    def wait_ready(self):
        res, out, err = 0, "", ""
        delay = 2
        attempts = math.ceil(self.readiness_timeout / delay)
        for attempt in range(attempts):
            res, out, err = Shell.get_res_stdout_stderr(
                f'clickhouse-client --port {self.port} --receive_timeout=5 --query "select 1"', verbose=True
            )
            if out.strip() == "1":
                print("Server ready")
                break
            else:
                print("Server not ready, wait")
            Utils.sleep(delay)
        else:
            Utils.print_formatted_error(
                f"Server not ready after [{attempts*delay}s]", out, err
            )
            return False
        return True

    def ask(self, query):
        return Shell.get_output(
            f'{self.server_path}/clickhouse-client --port {self.port} --query "{query}"'
        )

    @classmethod
    def run_test(
        cls, test_file, runs=None, max_queries=0, pr_number=0, results_path=f"{temp_dir}/perf_wd/", long=False,
        table_engine=None, time_limit=None, profile_seconds=10,
        binaries=(f"{perf_left}/clickhouse", f"{perf_right}/clickhouse"), queries_to_run=None,
    ):
        """Run one test XML with perf.py. Returns whether the test tore down cleanly, and the seconds
        perf.py spent in the profile runs of the queries whose time changed (its `profile-total` line)."""
        test_name = test_file.split("/")[-1].removesuffix(".xml")
        sw = Utils.Stopwatch()
        # --runs ("at least N runs per query") is passed only when explicitly
        # requested; by default the adaptive run policy decides the counts.
        runs_arg = f"--runs {runs}" if runs is not None else ""
        budget = cls.NIGHTLY_TEST_TIMEOUT_SEC if long else time_limit
        timeout_prefix = f"timeout -k 60 {math.ceil(budget)} " if budget is not None else ""
        # After the test file: the greedy nargs='*' of --queries-to-run would swallow it.
        queries_arg = f" --queries-to-run {' '.join(map(str, queries_to_run))}" if queries_to_run else ""
        if long:
            print(f"test-start {format_utc_date_time(utc_now())}")
        res, out, err = Shell.get_res_stdout_stderr(
            f"{timeout_prefix}./tests/performance/scripts/perf.py --host localhost localhost \
                --port {cls.LEFT_SERVER_PORT} {cls.RIGHT_SERVER_PORT} \
                --binary {binaries[0]} {binaries[1]} \
                --http-port {cls.LEFT_SERVER_HTTP_PORT} {cls.RIGHT_SERVER_HTTP_PORT} \
                {runs_arg} --max-queries {max_queries} --soft-max-queries \
                --profile-seconds {profile_seconds} \
                --pr-number {pr_number} \
                --stop-merges \
                {f'--table-engine {table_engine} ' if table_engine else ''}{test_file}{' --long' if long else ''}{queries_arg}",
            verbose=True,
            strip=False,
        )
        duration = sw.duration
        if budget is not None and res != 0:
            # A kill can tear the last line of the block-buffered output.
            out = out[: out.rfind("\n") + 1]
            expired = (
                f"wall-clock budget {cls.NIGHTLY_TEST_TIMEOUT_SEC}s"
                if long
                else f"the {math.ceil(budget)}s left before the job timeout"
            )
            err += f"{test_name}: perf.py exited with status {res} (124 = {expired} expired, 137 = killed)\n"
        lines = out.splitlines()
        # A skipped test exits before it connects, so it created nothing.
        clean = "teardown-complete" in lines or any(line.startswith("skipped\t") for line in lines)
        if long:
            print(f"test-end {format_utc_date_time(utc_now())}")
        if not clean:
            err += f"{test_name}: teardown incomplete, stopping the batch\n"
        if res != 0 or not clean:
            with open(f"{results_path}/{test_name}-err.log", "w") as f:
                f.write(err)
        else:
            Path(f"{results_path}/{test_name}-err.log").unlink(missing_ok=True)
        with open(f"{results_path}/{test_name}-raw.tsv", "w") as f:
            f.write(out)
        with open(f"{results_path}/wall-clock-times.tsv", "a") as f:
            f.write(f"{test_name}\t{duration}\n")
        profile_total = sum(float(line.split("\t")[1]) for line in lines if line.startswith("profile-total\t"))
        return clean, profile_total

    def terminate(self):
        print("Terminate ClickHouse process")
        timeout = 10
        if self.proc:
            Utils.terminate_process_group(self.proc.pid)

            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
                print(f"Process {self.proc.pid} terminated gracefully.")
            except Exception:
                print(
                    f"Process {self.proc.pid} did not terminate in {timeout} seconds, killing it..."
                )
                Utils.terminate_process_group(self.proc.pid, force=True)
                self.proc.wait()  # Wait for the process to be fully killed
                print(f"Process {self.proc} was killed.")
        if self.log_fd:
            self.log_fd.close()

    # The `futex` syscall number, by `uname -m`.
    FUTEX_SYSCALL = {"x86_64": 202, "aarch64": 98}

    def thread_stack_alignment(self):
        """Count the server threads blocked in `futex` by their sp mod 64.

        The residue is the same from run to run of one binary, because thread
        stacks start at a fixed offset from a page boundary (glibc puts the
        static TLS block at the top of every thread stack), and the idle threads
        sleep at the same depth of the same frames. A libc or toolchain change
        that moves the stacks shows up as a shifted histogram, which explains a
        slowdown of identical code (split stores, store-forwarding blocks).

        Reading `/proc/<pid>/task/<tid>/syscall` needs ptrace access, which Yama
        (`ptrace_scope` = 1) grants to an ancestor of the process without extra
        capabilities: this job started the servers, a `compare.sh` started later
        could not read it. Returns a row for the report.
        """
        proc = getattr(self, "proc", None)
        if proc is None or proc.poll() is not None:
            return ["", "server is not running in this process"]
        futex = self.FUTEX_SYSCALL[os.uname().machine]

        children = {}
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                stat = Path(f"/proc/{entry}/stat").read_text()
            except (FileNotFoundError, ProcessLookupError):
                continue  # exited meanwhile
            # The command name in parentheses may contain spaces.
            ppid = int(stat.rsplit(")", 1)[1].split()[1])
            children.setdefault(ppid, []).append(entry)
        pids, queue = [], [str(proc.pid)]
        while queue:
            pid = queue.pop()
            pids.append(pid)
            queue.extend(children.get(int(pid), []))

        residues = {}
        try:
            for pid in pids:
                try:
                    tasks = list(Path(f"/proc/{pid}/task").iterdir())
                except (FileNotFoundError, ProcessLookupError):
                    continue  # exited meanwhile
                for task in tasks:
                    try:
                        fields = (task / "syscall").read_text().split()
                    except (FileNotFoundError, ProcessLookupError):
                        continue  # exited meanwhile
                    # "<nr> <6 args> <sp> <pc>", or "running", or "-1 <sp> <pc>" outside a syscall.
                    if fields[0] == str(futex):
                        residue = int(fields[7], 16) % 64
                        residues[residue] = residues.get(residue, 0) + 1
        except PermissionError as e:
            return ["", f"cannot read thread state: {e}"]
        return [
            str(sum(residues.values())),
            ", ".join(f"{residue}: {count}" for residue, count in sorted(residues.items())),
        ]


def write_thread_stack_alignment(servers, path):
    """Write the thread stack alignment of the running servers for the report."""
    with open(path, "w", encoding="utf-8") as f:
        for name, server in servers:
            row = [name] + server.thread_stack_alignment()
            print(f"Thread stack alignment: {' | '.join(row)}")
            f.write("\t".join(row) + "\n")


def reference_timeout_warnings(workdir):
    """A warning for each SQL query that only reads and ran out of its time limit on the reference server only.

    `perf.py` measures such a query on the tested server, as a `partial` query that the report does not compare,
    and writes a `reference-timeout` line (query index, `prewarm` or `run`, limit in seconds) to the raw output of
    the test. A time limit exceeded on the tested server is an error of the test instead.
    """
    warnings = []
    for path in sorted(Path(workdir).glob("*-raw.tsv")):
        test = path.name.removesuffix("-raw.tsv")
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                fields = line.rstrip("\n").split("\t")
                if fields[0] != "reference-timeout" or len(fields) < 4:
                    continue
                run = "the prewarm run" if fields[2] == "prewarm" else "a measured run"
                warnings.append(
                    f"Query {fields[1]} of test '{test}' ran out of its time limit ({fields[3]} s) on the reference "
                    f"server in {run}: it is measured on the tested server only and is not compared"
                )
    return warnings


def parse_args():
    parser = argparse.ArgumentParser(description="ClickHouse Performance Tests Job")
    parser.add_argument("--ch-path", help="Path to clickhouse binary", default=temp_dir)
    parser.add_argument(
        "--test-options",
        help="Comma separated option(s) BATCH_NUM/BTATCH_TOT|?",
        default="",
    )
    parser.add_argument("--param", help="Optional job start stage", default=None)
    parser.add_argument("--test", help="Optional test name pattern", default="")
    parser.add_argument("--reference-path", help="Local reference clickhouse binary", default="")
    parser.add_argument(
        "--allow-non-thinlto",
        action="store_true",
        help="Compare a tested binary built without ThinLTO with the ThinLTO reference anyway",
    )
    return parser.parse_args()


def master_build_links(sha, build_type):
    """Links to the build of master commit `sha`, newest layout first.

    Ask praktika where `MasterCI` publishes builds now, so that a later change
    of the prefix layout is picked up here for free. Commits older than
    https://github.com/ClickHouse/ClickHouse/pull/110081 (2026-09) published
    their builds one level up, without the normalized workflow name, and the
    `release_base` baseline stays pinned to such a commit until the next release
    branch is cut - keep probing the legacy path until then."""
    prefix = _Environment.get_s3_prefix_static(
        pr_number=0, branch="master", sha=sha, workflow_name="MasterCI"
    )
    legacy_prefix = f"REFs/master/{sha}"
    return [
        f"https://clickhouse-builds.s3.us-east-1.amazonaws.com/{p}/{build_type}/clickhouse"
        for p in (prefix, legacy_prefix)
    ]


def find_master_build(commits, build_type):
    """The build link of the first of `commits` that has a build and its index in `commits`, or `(None, None)`."""
    for index, sha in enumerate(commits):
        for link in master_build_links(sha, build_type):
            if Shell.check(f"curl -sfI {link} > /dev/null"):
                return link, index
    return None, None


def local_master_track_commits(local_master_commits_to_check_for_build):
    """Master shas below the merge base for a local run, which has no `master_track_commits_sha` kv data."""
    # Prefer an explicit upstream master ref, then fall back to origin.
    master_ref = next(
        (
            ref
            for ref in ("upstream/master", "upstream/main", "origin/master", "origin/main")
            if Shell.check(f"git rev-parse --verify --quiet {ref} > /dev/null")
        ),
        None,
    )
    if master_ref is None:
        print(
            "WARNING: no upstream/origin master ref found; "
            "skipping local master-track commits"
        )
        return []
    # Resolve merge-base first so failures cannot make git log walk HEAD.
    merge_base = Shell.get_output(f"git merge-base HEAD {master_ref}").strip()
    if not merge_base:
        print(
            "WARNING: could not resolve merge-base with upstream master; "
            "skipping local master-track commits"
        )
        return []
    # Anchor on the newest master first-parent commit reachable from the merge-base.
    # `above` is the oldest newer commit; its first parent is the anchor.
    above = Shell.get_output(
        f"git rev-list --first-parent {master_ref} ^{merge_base} | tail -1"
    ).strip()
    anchor = Shell.get_output(f"git rev-parse {above}^").strip() if above else merge_base
    if not anchor:
        print(
            "WARNING: no master-side ancestor below the merge-base; "
            "skipping local master-track commits"
        )
        return []
    commits = Shell.get_output(
        f"git log --first-parent --format=%H -n {local_master_commits_to_check_for_build} "
        f"{anchor}"
    ).split()
    # Drop HEAD to avoid comparing a build with itself.
    head = Shell.get_output("git rev-parse HEAD").strip()
    if commits and commits[0] == head:
        commits.pop(0)
    return commits


LATEST_MASTER_BUILD_PREFIX = (
    "https://clickhouse-builds.s3.us-east-1.amazonaws.com/master/"
)
LOCAL_REFERENCE_FALLBACK_WARNING = (
    "No ancestor baseline build found. Comparing against the latest available master build. "
    "Results may include changes merged into master since this branch diverged."
)


# MasterCI builds these exactly like a PR build. The official build keeps debug
# info and sets the official-build flag, which change the code and move it.
PERFORMANCE_REFERENCE_BUILD_JOBS = {
    "build_amd_release": f"{JobNames.BUILD} ({BuildTypes.AMD_RELEASE_PERFORMANCE_REFERENCE})",
    "build_arm_release": f"{JobNames.BUILD} ({BuildTypes.ARM_RELEASE_PERFORMANCE_REFERENCE})",
}
PERFORMANCE_REFERENCE_BUILD_IMAGE = "clickhouse/binary-builder"


def find_performance_reference_build(commits, build_type):
    """The newest performance reference build of `commits` and the index in `commits`
    of the commit whose sources it was built from, or `(None, None)`.

    Commits before the first one with an official build are passed over, as in
    `find_master_build`. Past that commit, only the newest older reference build is
    taken, and only when `MasterCI` recorded the same sources and builder image
    digests for the job at both commits."""
    job_name = PERFORMANCE_REFERENCE_BUILD_JOBS[build_type]
    official_index = None
    sources = None
    for index, sha in enumerate(commits):
        link, _ = find_master_build([sha], Utils.normalize_string(job_name))
        if official_index is None:
            if link:
                return link, index
            if find_master_build([sha], build_type)[0] is None:
                continue
            official_index = index
            state, sources = master_job_build_inputs_digest(job_name, sha)
            if state != FETCH_OK or not sources:
                return None, None
            continue
        if not link:
            continue
        state, digest = master_job_build_inputs_digest(job_name, sha)
        if state != FETCH_OK or digest != sources:
            print(
                f"INFO: [{job_name}] build inputs digest at master {sha} is {digest}, "
                f"not {sources} as at master {commits[official_index]}"
            )
            return None, None
        print(f"INFO: [{job_name}] of master {sha} has the sources and builder image of master {commits[official_index]}")
        return link, official_index
    return None, None


def find_prev_build(info, build_type):
    """The reference build link, the master commits from the tested one down to the reference, and whether the
    reference is a performance reference build of the sources of the tested master commit."""
    commits = info.get_kv_data("master_track_commits_sha") or []
    if not commits and info.is_local_run:
        # for a local run let's check 50 commits
        commits = local_master_track_commits(50)
    # A PR candidate is compared with the performance reference build, made like
    # it. Master runs compare official builds. Private PR builds keep debug info.
    if info.pr_number > 0 and info.repo_name == "ClickHouse/ClickHouse":
        link, index = find_performance_reference_build(commits, build_type)
        if link:
            print(f"Reference: performance reference build {link}")
            return link, commits[: index + 1], index == 0
        print("WARNING: no performance reference build, the reference is the official build")
    link, index = find_master_build(commits, build_type)
    if link or not info.is_local_run:
        return link, commits[: index + 1] if link else [], False

    # `build_master_head_hook` publishes these release binaries even when the
    # master tip has no build yet. No local history or GitHub credentials are needed.
    arch = {"build_arm_release": "aarch64", "build_amd_release": "amd64"}[build_type]
    link = f"{LATEST_MASTER_BUILD_PREFIX}{arch}/clickhouse"
    if Shell.check(f"curl --connect-timeout 5 --max-time 15 -sfI {link} > /dev/null"):
        print(f"WARNING: {LOCAL_REFERENCE_FALLBACK_WARNING} Reference: {link}")
        return link, [], False
    print(f"WARNING: latest master reference build is also unavailable: {link}")
    return None, [], False


def stale_reference_warning(reference_chain):
    """Why the reference build is older than the tested master revision, or "" when it is not.

    `reference_chain` is the master commits from the tested one down to the reference, as `find_prev_build` returns."""
    if len(reference_chain) < 2:
        return ""
    tested, reference = reference_chain[0], reference_chain[-1]
    behind = len(reference_chain) - 1
    return (
        f"The reference is master {reference[:12]}, {behind} commit{'s' if behind > 1 else ''} behind master {tested[:12]} "
        "tested with this change, which had no build yet. Changes merged into master in between show up as "
        f"changes of this PR: https://github.com/ClickHouse/ClickHouse/compare/{reference}...{tested}"
    )


def find_base_release_build(info, build_type):
    commits = info.get_kv_data("release_branch_base_sha_with_predecessors") or []
    assert commits, "No commits found to fetch reference build"
    return find_master_build(commits, build_type)[0]


# The number of distinct "slower" queries that fails the whole performance
# check when the cumulative `release_base` mode has no previous master run to
# compute a delta against. `report.py` embeds a status into `report.html`, but
# `main` below discards it ("always green mode") and recomputes the final
# status: in `master_head` mode from the performance dashboard's verdict (see
# `perf_dashboard_gate`; from the shard's slower count when the dashboard
# cannot answer), in `release_base` mode from the slower counts below.
# The value must stay synchronized with the slower-queries threshold in
# `ci/jobs/scripts/perf/report.py`. It is intentionally high: a handful of
# "slower" queries is dominated by CI noise (a single bad shard run, frequency
# scaling, or code-layout artifacts can push several unrelated micro benchmarks
# over their per-query thresholds at once).
SLOWER_QUERIES_FAIL_THRESHOLD = 10

# The gate for the cumulative `release_base` mode. That comparison accumulates
# every performance change since the release branch point, so an absolute
# slower-count gate inevitably drifts into permanent red: once master collects
# more than SLOWER_QUERIES_FAIL_THRESHOLD slower queries in one shard, the
# check fails on every commit until the next release resets the baseline, and
# the status stops pointing at any specific commit. Instead, fail only when
# the slower count grew by more than this delta compared to the previous
# master run of the same job - red then blames the commit that introduced the
# regression and recovers on the next commit by itself. Measured on 10 days of
# master runs: run-to-run count-delta noise is p90 <= 3 per shard, while real
# regression landings showed +8..+16 (e.g. the `direct_dictionary` regression,
# https://github.com/ClickHouse/ClickHouse/issues/115803).
SLOWER_QUERIES_DELTA_FAIL_THRESHOLD = 5


def parse_slower_count(message):
    match = re.search(r"(|.* )(\d+) slower.*", message)
    return int(match.group(2).strip()) if match else 0


# A genuine perf summary produced by `report.py` is either "See the report"
# (nothing notable) or a comma-separated list of "<N> too long", "<N> faster",
# "<N> slower", "<N> unstable" phrases. "<N> errors" is deliberately excluded:
# a run with errors may have skipped queries, so its slower count would
# understate the baseline. Everything else - "No status in report.",
# "No message in report.", "Failed to parse the report.", "Errors while
# building the report." - is a failure sentinel, not a summary.
_PERF_SUMMARY_PART_RE = re.compile(r"^\d+ (too long|faster|slower|unstable)$")


def is_perf_summary_message(message):
    """Return True when a lowercased result message is a normal perf summary
    that can serve as a slower-count baseline."""
    # A previous run of this job appends "; release base ...; delta vs prev
    # master run (...)" to its own summary - ignore everything after the
    # first ";".
    summary = message.split(";")[0].strip()
    if summary == "see the report":
        return True
    parts = [p.strip() for p in summary.split(",")]
    return all(_PERF_SUMMARY_PART_RE.match(p) for p in parts)


# The marker a `release_base` run appends to its own result message so that the
# next master run can tell which release baseline the count was measured
# against. `release_base` is cumulative since the release branch point, so the
# counts of two runs are comparable only when both used the same baseline.
_RELEASE_BASE_MARKER = "release base"
_RELEASE_BASE_RE = re.compile(rf"{_RELEASE_BASE_MARKER} ([0-9a-f]+)")


def format_release_base_marker(release_base_sha):
    return f"; {_RELEASE_BASE_MARKER} {release_base_sha[:12]}"


def parse_release_base(message):
    """Return the release baseline sha recorded in a lowercased result message,
    or None when the message carries no marker (a run that predates it)."""
    match = _RELEASE_BASE_RE.search(message)
    return match.group(1) if match else None


def too_many_slow(message):
    return parse_slower_count(message) > SLOWER_QUERIES_FAIL_THRESHOLD


class PerfDashboardError(Exception):
    """The performance dashboard could not deliver a verdict for this shard."""


class PerfDashboardRejected(PerfDashboardError):
    """The dashboard refused the request itself, so sending it again cannot help."""


class PerfDashboardUnavailable(PerfDashboardError):
    """The dashboard, or the CIDB tables it reads, did not answer for this shard before the deadline."""


# Measured backend-outage signatures in the dashboard's application errors.
DASHBOARD_OUTAGE_SIGNATURES = ("connect: connection refused", "context canceled", "Unknown table expression identifier", ": EOF")


def dashboard_did_not_answer(status, body):
    """Whether an HTTP error means the dashboard could not answer yet, not that the request is wrong."""
    try:
        envelope = json.loads(body)
    except ValueError:
        envelope = None
    is_app = isinstance(envelope, dict) and all(isinstance(envelope.get(k), str) for k in ("code", "message"))
    message = envelope["message"] if is_app else None
    if message is None:
        return status in (502, 503, 504)  # not the application: a gateway in front of a down backend
    if status == 404:
        return "code = NotFound" in message  # the run or test is not ingested yet
    return status >= 500 and any(s in message for s in DASHBOARD_OUTAGE_SIGNATURES)


def dashboard_api_request(path, params=None, body=None, *, deadline):
    """Request `path` from the dashboard API and return the decoded JSON body:
    a `POST` of `body` as JSON when it is given, a `GET` otherwise.

    Every failure, transport or HTTP, is raised as `PerfDashboardError` so the
    caller can retry the whole step or fail the check with the reason. It is a
    `PerfDashboardUnavailable` when the dashboard did not answer: a transport
    failure, or an HTTP error that `dashboard_did_not_answer` recognizes. It is
    a `PerfDashboardRejected` for any other HTTP 4xx.
    No request starts after `deadline`. Each socket operation of a request
    waits at most 60 s, or the time that was left when the request started."""
    url = f"{PERF_DASHBOARD_API_URL}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise PerfDashboardUnavailable(f"no time left for a request to [{url}]")
    request = urllib.request.Request(url)
    if body is not None:
        request = urllib.request.Request(
            url, data=json.dumps(body).encode("utf-8"), headers={"Content-Type": "application/json"}
        )
    try:
        with urllib.request.urlopen(request, timeout=min(60, remaining)) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", errors="replace").strip()
        except (OSError, http.client.IncompleteRead) as read_error:
            raise PerfDashboardUnavailable(f"HTTP {e.code} for [{url}], body cut short: {read_error!r}") from e
        if dashboard_did_not_answer(e.code, body):
            error_type = PerfDashboardUnavailable
        else:
            error_type = PerfDashboardRejected if 400 <= e.code < 500 else PerfDashboardError
        raise error_type(f"HTTP {e.code} for [{url}]: {body[:300]}") from e
    except urllib.error.URLError as e:
        transport = isinstance(e.reason, OSError)
        raise (PerfDashboardUnavailable if transport else PerfDashboardError)(f"request to [{url}] failed: {e}") from e
    except (TimeoutError, ConnectionError, http.client.IncompleteRead) as e:
        raise PerfDashboardUnavailable(f"request to [{url}] failed: {e}") from e
    except ValueError as e:
        raise PerfDashboardError(f"request to [{url}] failed: {e}") from e


def dashboard_list(data, key):
    """`data[key]` of a dashboard answer, which must be a list; anything else is a malformed answer."""
    value = data.get(key) if isinstance(data, dict) else None
    if not isinstance(value, list):
        raise PerfDashboardError(f"malformed dashboard answer: no list [{key}]")
    return value


def dashboard_run_id(info, deadline):
    """The dashboard's identifier of the comparison run this job belongs to.

    PR runs are keyed by PR number and head sha. Master runs carry a
    timestamp suffix that only the dashboard knows, so they are looked up by
    sha; the newest run for the sha is the one this job uploads into."""
    if info.pr_number:
        return f"pr-{info.pr_number}-{info.sha}"
    data = dashboard_api_request("/runs", {"scope": "master", "q": info.sha[:12]}, deadline=deadline)
    identities = []
    for item in dashboard_list(data, "items"):
        identity = item.get("identity") if isinstance(item, dict) else None
        if not isinstance(identity, dict) or not all(
            isinstance(identity.get(k), str) and identity[k] for k in ("newSha", "runId", "runTime")
        ):
            raise PerfDashboardError(
                "malformed dashboard answer: [items] row without [identity.newSha, identity.runId, identity.runTime]"
            )
        if identity["newSha"] == info.sha:
            identities.append(identity)
    if not identities:
        raise PerfDashboardUnavailable(f"no master run for sha {info.sha} yet")
    identities.sort(key=lambda identity: identity["runTime"], reverse=True)
    return identities[0]["runId"]


_TSV_ESCAPES = {"b": "\b", "f": "\f", "r": "\r", "n": "\n", "t": "\t", "0": "\0", "'": "'", "\\": "\\"}
_TSV_ESCAPE_RE = re.compile(r"\\(.)", re.DOTALL)


def tsv_unescape(value):
    """A string field of a TSV file written by ClickHouse, as the string it stands for."""
    if "\\" not in value:
        return value
    return _TSV_ESCAPE_RE.sub(lambda m: _TSV_ESCAPES.get(m.group(1), m.group(0)), value)


def read_shard_measurements(metrics_tsv_path, raw_metrics_path, require_samples):
    """What the dashboard judges this shard by, as the `queries` of its `POST /judge` request: for every
    query with the gate metric, its `DASHBOARD_JUDGE_METRICS` rows of `report/all-query-metrics.tsv`
    (columns: metric, left, right, diff, times_change, stat_threshold, test, query_index, query_display_name, ...)
    and the gate metric of each of its runs on the two servers from `analyze/raw-query-metrics-upload.tsv`
    (columns: test, query_index, query_display_name, metric, version, query_id, value), in the order of the file.

    A metric with a value that is not a finite number is left out. Raises `PerfDashboardError` when
    `require_samples` is set and the shard has no samples: without them the dashboard confirms no slowdown."""
    queries = {}
    with open(metrics_tsv_path, "r", encoding="utf-8", newline="\n") as f:
        for line in f:
            row = line.rstrip("\n").split("\t")
            if len(row) < 9 or row[0] not in DASHBOARD_JUDGE_METRICS:
                continue
            values = [float(row[i]) for i in (1, 2, 3, 5)]
            if not all(math.isfinite(v) for v in values):
                continue
            key = (row[6], int(row[7]))
            query = queries.setdefault(
                key,
                {
                    "test": tsv_unescape(row[6]),
                    "queryIndex": key[1],
                    "queryDisplayName": tsv_unescape(row[8]),
                    "metrics": [],
                    "oldSamples": [],
                    "newSamples": [],
                },
            )
            query["metrics"].append(
                {
                    "metric": row[0],
                    "oldValue": values[0],
                    "newValue": values[1],
                    "diff": values[2],
                    "statThreshold": values[3],
                }
            )
    queries = {
        key: query
        for key, query in queries.items()
        if any(m["metric"] == DASHBOARD_GATE_METRIC for m in query["metrics"])
    }
    samples = 0
    if os.path.isfile(raw_metrics_path):
        marker = f"\t{DASHBOARD_GATE_METRIC}\t"
        with open(raw_metrics_path, "r", encoding="utf-8", newline="\n") as f:
            for line in f:
                if marker not in line:
                    continue
                row = line.rstrip("\n").split("\t")
                if len(row) != 7 or row[3] != DASHBOARD_GATE_METRIC:
                    continue
                query = queries.get((row[0], int(row[1])))
                value = float(row[6])
                if query is None or not math.isfinite(value):
                    continue
                query["oldSamples" if row[4] == "0" else "newSamples"].append(value)
                samples += 1
    if require_samples and queries and not samples:
        raise PerfDashboardError(f"no {DASHBOARD_GATE_METRIC} samples of this shard's queries in [{raw_metrics_path}]")
    return list(queries.values())


def dashboard_query_link(run_id, test, query_index):
    """The dashboard page of a test, with one of its queries selected."""
    return (
        f"{PERF_DASHBOARD_URL}/runs/{urllib.parse.quote(run_id)}"
        f"/tests/{urllib.parse.quote(test)}?query_index={query_index}"
    )


def dashboard_slowdowns(data, arch, shard_queries):
    """Slowdown rows of this shard with the dashboard's confidence tier, from its answer `data`."""
    rows = []
    for row in dashboard_list(data, "slowdowns"):
        confidence = row.get("confidence") if isinstance(row, dict) else None
        tier = confidence.get("tier") if isinstance(confidence, dict) else None
        if (
            not (isinstance(tier, str) and tier)
            or not all(isinstance(row.get(k), str) for k in ("arch", "metric", "test"))
            or type(row.get("queryIndex")) is not int
        ):
            raise PerfDashboardError(
                "malformed dashboard answer: [slowdowns] row without [arch, metric, test, queryIndex, confidence.tier]"
            )
        if row.get("arch") != arch:
            continue
        if row.get("metric") != DASHBOARD_GATE_METRIC:
            continue
        if (row.get("test"), row.get("queryIndex")) not in shard_queries:
            continue
        rows.append(
            {
                "test": row.get("test"),
                "query_index": row.get("queryIndex"),
                "old": row.get("oldValue"),
                "new": row.get("newValue"),
                "diff_percent": row.get("diffPercent"),
                "tier": tier,
                "reason": confidence.get("reason") or "",
                "confirmation_threshold": confidence.get("confirmationThreshold"),
            }
        )
    return rows


def dashboard_run_links(info, deadline):
    """A function of (test, query_index) that gives the dashboard page of a query of this run.

    A PR run is keyed by PR number and head sha. A master run's page needs the identifier the dashboard
    gives the run once it is uploaded; until then the link is to the history of the query on master."""
    if not info.pr_number:
        try:
            run_id = dashboard_run_id(info, deadline)
        except PerfDashboardError as e:
            print(f"The run has no page on the performance dashboard yet, linking to the history of each query: {e}")
            return lambda test, query_index: (
                f"{PERF_DASHBOARD_URL}/history/{urllib.parse.quote(test, safe='')}/{query_index}"
            )
    else:
        run_id = f"pr-{info.pr_number}-{info.sha}"
    return lambda test, query_index: dashboard_query_link(run_id, test, query_index)


def perf_dashboard_gate(
    info, arch, metrics_tsv_path, raw_metrics_path, reference_sha, tested_sha, deadline
):
    """Ask the performance dashboard for its verdict on this shard.

    Sends the shard's measurements (`read_shard_measurements`) to the dashboard, which judges them
    together with what other shards of the run have uploaded, against the history it keeps, and stores
    nothing. Returns the slowdown rows of this shard and arch whose confidence tier is in
    `DASHBOARD_BLOCKING_TIERS`. The gate no longer depends on this job's CIDB uploads: they happen
    after the job in the `perf_cidb_upload_hook` post-hook.
    A failed request is repeated until `deadline`, except one the dashboard rejected (`PerfDashboardRejected`).
    Raises `PerfDashboardUnavailable` when no verdict could be obtained because CIDB or the dashboard
    did not answer, and another `PerfDashboardError` for every other reason; the caller fails the check
    on the latter rather than passing a run nobody has judged. No request starts once `deadline` has passed."""
    queries = read_shard_measurements(metrics_tsv_path, raw_metrics_path, require_samples=info.pr_number > 0)
    if not queries:
        raise PerfDashboardError(
            f"no {DASHBOARD_GATE_METRIC} rows in [{metrics_tsv_path}]"
        )
    shard_queries = {(query["test"], query["queryIndex"]) for query in queries}
    request = {
        "prNumber": info.pr_number,
        "newSha": tested_sha,
        "oldSha": reference_sha,
        "arch": arch,
        "instanceId": info.instance_id or "",
        "queries": queries,
    }

    hard_reason = None
    reason = "it was spent before the first request"
    while True:
        if time.monotonic() >= deadline:
            if hard_reason not in (None, reason):
                reason = f"{reason}; earlier: {hard_reason}"
            raise (PerfDashboardError if hard_reason else PerfDashboardUnavailable)(
                f"dashboard did not judge this shard within the upload budget: {reason}"
            )
        try:
            rows = dashboard_slowdowns(
                dashboard_api_request("/judge", body=request, deadline=deadline), arch, shard_queries
            )
            break
        except PerfDashboardRejected:
            raise
        except PerfDashboardUnavailable as e:
            reason = str(e)
        except PerfDashboardError as e:
            reason = str(e)
            hard_reason = hard_reason or reason
        print(f"Waiting for the performance dashboard: {reason}")
        time.sleep(min(DASHBOARD_POLL_INTERVAL_SEC, max(0, deadline - time.monotonic())))

    for row in rows:
        print(
            f"Dashboard slowdown: {row['test']} #{row['query_index']} "
            f"{row['old']} -> {row['new']} ({row['diff_percent'] * 100:+.1f}%), "
            f"tier [{row['tier']}]: {row['reason']}"
        )
    blocking = [row for row in rows if row["tier"] in DASHBOARD_BLOCKING_TIERS]
    if blocking:
        link = dashboard_run_links(info, deadline)
        for row in blocking:
            row["link"] = link(row["test"], row["query_index"])
    return blocking


_TSV_UINT_RE = re.compile(r"[0-9]+")
_TSV_FLOAT_RE = re.compile(r"-?[0-9]+(\.[0-9]+)?(e[-+]?[0-9]+)?")


def read_slower_queries(path):
    """The rows of `report/changed-perf.tsv` that `report.py` counts as slower, as
    {(test, query_index): (query_display_name, diff)} with the strings escaped as in the file.
    None when the file is missing or a row does not parse."""
    if not os.path.isfile(path):
        return None
    slower = {}
    with open(path, "r", encoding="utf-8", newline="") as f:
        lines = f.read().split("\n")
    for line in filter(None, lines):
        fields = line.split("\t")
        if (
            len(fields) != 13
            or not _TSV_UINT_RE.fullmatch(fields[9])
            or not _TSV_UINT_RE.fullmatch(fields[11])
            or not _TSV_FLOAT_RE.fullmatch(fields[3])
            or not math.isfinite(float(fields[3]))
        ):
            print(f"WARNING: unexpected row in [{path}]: {line[:200]!r}")
            return None
        diff = float(fields[3])
        if int(fields[9]) and diff >= 0:
            slower[(fields[10], int(fields[11]))] = (fields[12], diff)
    return slower


def shared_slowdowns(slower, arch, pr_number):
    """The keys of `slower` (see `read_slower_queries`) that at least `FALLBACK_SHARED_MIN_OTHER_PRS` other PRs
    had with the same display name, at `FALLBACK_SHARED_MIN_FRACTION` of the difference or more, on `arch` within
    `FALLBACK_SHARED_DAYS` days. None when CIDB did not answer or the answer does not parse."""
    if not slower:
        return set()
    terms = " OR ".join(
        f"(test = '{escape_sql_string(test)}' AND query_index = {query_index}"
        f" AND diff >= {FALLBACK_SHARED_MIN_FRACTION * diff!r})"
        for (test, query_index), (_, diff) in slower.items()
    )
    query = f"""\
SELECT test, query_index, query_display_name, uniqExact(pr_number)
FROM {HISTORICAL_DATA_TABLE}
WHERE event_date >= today() - {FALLBACK_SHARED_DAYS + 1}
    AND event_time >= now() - INTERVAL {FALLBACK_SHARED_DAYS} DAY
    AND metric = '{DASHBOARD_GATE_METRIC}' AND arch = '{escape_sql_string(arch)}' AND pr_number != {int(pr_number)}
    AND workflow_name IN ('PR', 'MasterCI')
    AND ({terms})
GROUP BY test, query_index, query_display_name
FORMAT TSV"""
    answer = CIDBCluster(url=PLAY_CIDB_URL, user="", pwd="").do_select_query(query, retries=1, timeout=20)
    if answer is None:
        return None
    other_prs = {}
    for line in filter(None, answer.split("\n")):
        fields = line.split("\t")
        if len(fields) != 4 or not _TSV_UINT_RE.fullmatch(fields[1]) or not _TSV_UINT_RE.fullmatch(fields[3]):
            print(f"WARNING: unexpected line in the CIDB answer: {line[:200]!r}")
            return None
        other_prs[(fields[0], int(fields[1]), fields[2])] = int(fields[3])
    return {
        key
        for key, (display_name, _) in slower.items()
        if other_prs.get((*key, display_name), 0) >= FALLBACK_SHARED_MIN_OTHER_PRS
    }


def judge_without_dashboard(summary, error, slower=None, shared=None):
    """Status and message suffix for a `master_head` shard whose dashboard verdict is unavailable.

    The dashboard replaced a gate that failed only above 10 slower queries and so passed a single
    large regression; without the dashboard, any slower query of this shard's report fails, except
    those in `shared` (`shared_slowdowns` of `slower`, given for a PR shard)."""
    suffix = f"; performance dashboard verdict unavailable: {error}"
    if not is_perf_summary_message(summary.lower()):
        return Result.Status.FAIL, suffix
    count = parse_slower_count(summary.lower())
    suffix += f"; judged by this shard's report instead: {count} slower"
    if not count:
        return Result.Status.OK, suffix
    if slower is None or len(slower) != count:
        return Result.Status.FAIL, suffix
    if shared is None:
        return Result.Status.FAIL, f"{suffix}; the CIDB lookup of other PRs' slowdowns failed"
    if shared:
        suffix += (
            f"; not counted, about as slow in {FALLBACK_SHARED_MIN_OTHER_PRS} or more other PRs on this arch"
            f" within {FALLBACK_SHARED_DAYS} days: "
            + ", ".join(f"{test} #{query_index}" for test, query_index in sorted(shared))
        )
    return (Result.Status.FAIL if any(key not in shared for key in slower) else Result.Status.OK), suffix


# The verdict of `scripts/perf/code_placement.py` that makes a reproduced slowdown non-blocking, the number of
# its runs of a query on each server at every stack placement, and the number of flagged queries up to which
# the runs are made.
CODE_PLACEMENT_VERDICT = "placement"
CODE_PLACEMENT_RUNS = 5
CODE_PLACEMENT_MAX_QUERIES = 10


def read_code_placement_verdicts(path):
    """{(test, query index): (verdict, summary)} written by `scripts/perf/code_placement.py`. The file is
    absent when the check was not made; a query that is not in it keeps the verdict of the rerun."""
    verdicts = {}
    if not path.exists():
        return verdicts
    with path.open(encoding="utf-8") as source:
        for line in source:
            fields = line.rstrip("\n").split("\t")
            if len(fields) != 4 or not fields[1].isdigit():
                raise PerfDashboardError("Malformed code placement verdicts")
            verdicts[fields[0], int(fields[1])] = (fields[2], fields[3])
    return verdicts


def confirm_dashboard_regressions(regressions, pr_number, workdir, end=None):
    """Rerun dashboard blockers once on fresh servers; missing evidence stays blocking.

    Reuse the shard confirmation measurements/randomization test, but carry the
    dashboard's practical threshold instead of the shard's 15%/per-test floor.
    Original samples and the dashboard classification are left intact.
    """
    rows = [dict(row, confirmation_passed=False) for row in regressions]
    if not rows:
        return rows
    if len(rows) > 100:
        for row in rows:
            row["confirmation"] = "Not rerun: exceeds the 100-query confirmation limit"
        return rows

    selected = {}
    for row in rows:
        threshold = row.get("confirmation_threshold")
        if (
            not isinstance(threshold, (int, float))
            or isinstance(threshold, bool)
            or not math.isfinite(threshold)
            or threshold <= 0
        ):
            row["confirmation"] = (
                "Not rerun: dashboard confirmationThreshold unavailable"
            )
            continue
        test, index = row["test"], row["query_index"]
        diff = row["diff_percent"]
        if (
            not isinstance(test, str)
            or not re.fullmatch(r"[A-Za-z0-9_-]+", test)
            or type(index) is not int
            or index < 0
            or not isinstance(diff, (int, float))
            or not math.isfinite(diff)
            or diff <= 0
            or (test, index) in selected
        ):
            raise PerfDashboardError("Invalid dashboard confirmation query")
        row["confirmation"] = (
            "Confirmation unavailable: missing or failed rerun; remains blocking"
        )
        selected[test, index] = row
    if not selected:
        return rows
    timeout = 1500 if end is None else min(1500, end - time.monotonic())
    if timeout <= DASHBOARD_CONFIRM_END_RESERVE_SEC:
        for row in selected.values():
            row["confirmation"] = "Not rerun: no time left before the job timeout; remains blocking"
        return rows

    workdir = Path(workdir).resolve()
    output_dir = workdir / "analyze-dashboard-confirm"
    # Remove stale results before starting: an interrupted/resumed job must not
    # accept the previous attempt's successful measurements.
    if output_dir.exists():
        shutil.rmtree(output_dir)
    query_file = workdir / "dashboard-confirm-queries.tsv"
    with query_file.open("w", encoding="utf-8") as out:
        for (test, index), row in selected.items():
            out.write(
                f"{test}\t{index}\t{row['diff_percent']}\t0\t{row['confirmation_threshold']}\n"
            )

    script = Path(__file__).resolve().parent / "scripts/perf/compare.sh"
    env = dict(
        os.environ,
        stage="confirm_dashboard",
        PR_TO_TEST=str(pr_number),
        CHPC_CONFIRM_QUERIES=str(query_file),
        # compare.sh counts `CHPC_CONFIRM_DEADLINE_SEC` from its own start, like `SECONDS`.
        CHPC_CONFIRM_DEADLINE_SEC=str(int(timeout - DASHBOARD_CONFIRM_END_RESERVE_SEC)),
    )
    # The reruns also make the runs for the code placement check (`scripts/perf/code_placement.py`).
    # Not when many queries are flagged: that is a change of the code, and the runs take time.
    if len(selected) <= CODE_PLACEMENT_MAX_QUERIES:
        env["CHPC_CODE_PLACEMENT_RUNS"] = str(CODE_PLACEMENT_RUNS)
    exit_code = Shell.run(
        quote(str(script)),
        cwd=str(workdir),
        env=env,
        log_file=str(workdir / "dashboard-confirm.log"),
        timeout=timeout,
    )
    if exit_code:
        for row in selected.values():
            row["confirmation"] = (
                f"Confirmation failed (exit {exit_code}); remains blocking"
            )
        return rows

    stats_file = output_dir / "query-metric-stats.tsv"
    if not stats_file.exists():
        return rows
    stats = {}
    invalid = set()
    with stats_file.open(encoding="utf-8") as source:
        for fields in csv.reader(source, delimiter="\t"):
            # Malformed/unattributable output cannot clear any failures.
            if len(fields) != 6:
                raise PerfDashboardError("Malformed dashboard confirmation statistics")
            try:
                key = (fields[4], int(fields[5]))
                arrays = [json.loads(value) for value in fields[:4]]
                if any(
                    not isinstance(value, list) or len(value) != 1 for value in arrays
                ):
                    raise ValueError("Expected one client_time metric")
                values = [value[0] for value in arrays]
                if any(
                    type(value) not in (int, float) or not math.isfinite(value)
                    for value in values
                ):
                    raise ValueError("Non-finite confirmation statistics")
                left, right, diff, noise = values
                if left <= 0 or right <= 0 or diff <= -1 or noise < 0:
                    raise ValueError("Invalid confirmation statistics")
            except (ValueError, TypeError) as e:
                raise PerfDashboardError(
                    f"Invalid dashboard confirmation statistics: {e}"
                ) from e
            if key in stats:
                invalid.add(key)
            stats[key] = (diff, noise)
    code_placement = read_code_placement_verdicts(output_dir / "code-placement.tsv")
    for key, row in selected.items():
        if key not in stats or key in invalid:
            continue
        diff, noise = stats[key]
        reproduced = diff > row["confirmation_threshold"] and diff >= noise
        row["confirmation_passed"] = not reproduced
        verdict = "Reproduced" if reproduced else "Did not reproduce; non-blocking"
        row["confirmation"] = (
            f"{verdict} after server restart: {diff * 100:+.1f}%, "
            f"dashboard threshold {row['confirmation_threshold'] * 100:.1f}%, "
            f"rerun statistical threshold {noise * 100:.1f}%"
        )
        if reproduced and key in code_placement:
            placement_verdict, summary = code_placement[key]
            if placement_verdict == CODE_PLACEMENT_VERDICT:
                # The same machine code does the same work at other addresses: the next
                # unrelated change moves it again, so this is not a property of the change.
                row["confirmation_passed"] = True
                row["confirmation"] += f". Code placement; non-blocking: {summary}"
            else:
                row["confirmation"] += f". Code placement check: {placement_verdict} ({summary})"
    return rows


def build_dashboard_results_children(regressions):
    """Keep every dashboard blocker visible, including those cleared by a rerun."""
    children = []
    for row in regressions:
        sub = Result(
            name=f"{row['test']} #{row['query_index']}",
            status=(
                Result.Status.OK
                if row.get("confirmation_passed")
                else Result.Status.FAIL
            ),
            info=(
                f"{DASHBOARD_GATE_METRIC} {row['old']} -> {row['new']} "
                f"({row['diff_percent'] * 100:+.1f}%), {row['tier']}: {row['reason']}"
                + (f". {row['confirmation']}" if row.get("confirmation") else "")
                + (f". {row['layout']}" if row.get("layout") else "")
            ),
        )
        sub.set_label(
            "dashboard",
            link=row["link"],
            hint="This query on the performance dashboard (samples, history)",
        )
        children.append(sub)
    return children


_RUN_NUMBER_RE = re.compile(r"\.run(\d+)$")


def _parse_query_run(fields):
    """`(query_index, version, run, time)` of a row of `analyze/query-runs.tsv`, None if it does not parse."""
    if (
        len(fields) != 5
        or not _TSV_UINT_RE.fullmatch(fields[1])
        or fields[3] not in ("0", "1")
        or not _TSV_FLOAT_RE.fullmatch(fields[4])
    ):
        return None
    run = _RUN_NUMBER_RE.search(fields[2])
    return (int(fields[1]), int(fields[3]), int(run.group(1)), float(fields[4])) if run else None


def _reference_rises(reference):
    """Whether `(run, time)` pairs of the reference server have corr(run, time) or time(last run) / time(first run)
    above the run-trend bounds. True without enough runs to judge (the reference server did not run the query)."""
    if len(reference) < RUN_TREND_MIN_RUNS:
        return True
    runs, times = zip(*sorted(reference))
    if len(set(runs)) == 1 or len(set(times)) == 1:
        return False
    return statistics.correlation(runs, times) > RUN_TREND_MIN_CORR or (
        times[0] > 0 and times[-1] / times[0] > RUN_TREND_MIN_GROWTH
    )


def read_query_runs(query_runs_path, test_names):
    """The runs of the queries of `test_names` in compare.sh's `test, query_index, query_id, version, time` rows, as
    {(test, query_index): ([(run, time)] of the reference server, [(run, time)] of the tested one)}.

    Raises on a row of `test_names` that does not parse.
    """
    series = {}
    with open(query_runs_path, encoding="utf-8", newline="") as f:
        for fields in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
            if not fields or fields[0] not in test_names:
                continue
            row = _parse_query_run(fields)
            if row is None:
                raise ValueError(f"unexpected row in [{query_runs_path}]: {fields!r}")
            query_index, version, run, time_s = row
            series.setdefault((fields[0], query_index), ([], []))[version].append((run, time_s))
    return series


def read_read_only_queries(read_only_path, test_names):
    """The `(test, query_index)` pairs of `test_names` that perf.py marks read-only (`test, query_index` rows of
    `read_only_path`); empty if the file does not exist. Raises on a row of `test_names` that does not parse.
    """
    read_only = set()
    if os.path.exists(read_only_path):
        with open(read_only_path, encoding="utf-8", newline="") as f:
            for fields in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
                if not fields or fields[0] not in test_names:
                    continue
                if len(fields) != 2 or not _TSV_UINT_RE.fullmatch(fields[1]):
                    raise ValueError(f"unexpected row in [{read_only_path}]: {fields!r}")
                read_only.add((fields[0], int(fields[1])))
    return read_only


def find_run_trends(series, read_only):
    """The queries of `series` (see `read_query_runs`) that get slower run over run on the tested server.

    Queries of `read_only` (see `read_read_only_queries`) are skipped: their runs cannot change what the next run
    reads. Returns a dict per flagged query in (test, query_index) order.
    """
    trends = []
    for (test, query_index), (reference, tested) in sorted(series.items()):
        if (test, query_index) in read_only or len(tested) < RUN_TREND_MIN_RUNS:
            continue
        runs, times = zip(*sorted(tested))
        if times[0] <= 0 or len(set(times)) == 1 or len(set(runs)) == 1:
            continue
        corr = statistics.correlation(runs, times)
        growth = times[-1] / times[0]
        if corr > RUN_TREND_MIN_CORR and growth > RUN_TREND_MIN_GROWTH:
            trends.append(
                {
                    "test": test,
                    "query_index": query_index,
                    "corr": corr,
                    "growth": growth,
                    "tested": times,
                    "reference": [t for _, t in sorted(reference)],
                    "reference_rises": _reference_rises(reference),
                }
            )
    return trends


def find_unstable_queries(workdir, series, test_names, tests_only, skip):
    """The unstable queries of `test_names`, except the `(test, query_index)` pairs of `skip`, as a dict per query in
    (test, query_index) order.

    With `tests_only` (both servers run the same code), the queries `report/all-queries.tsv` marks changed or
    unstable; raises on a row that does not parse, unless it names another test. Otherwise, and with `tests_only` for
    the queries that ran only on the tested server (the report does not compare them), the queries of `series` (see
    `read_query_runs`) whose runs on the tested server have a standard deviation above
    `UNSTABLE_MAX_RELATIVE_STDDEV` of their median.
    """
    unstable = []
    if tests_only:
        path = f"{workdir}/report/all-queries.tsv"
        with open(path, "r", encoding="utf-8", newline="") as f:
            lines = f.read().split("\n")
        # changed_fail, unstable_fail, left, right, times_change, diff, stat_threshold, test, query_index, query_display_name
        for fields in (line.split("\t") for line in filter(None, lines)):
            if len(fields) > 7 and fields[7] not in test_names:
                continue
            if (
                len(fields) != 10
                or fields[0] not in ("0", "1")
                or fields[1] not in ("0", "1")
                or not _TSV_UINT_RE.fullmatch(fields[8])
                or not all(_TSV_FLOAT_RE.fullmatch(fields[k]) for k in (2, 3, 5, 6))
            ):
                raise ValueError(f"unexpected row in [{path}]: {fields!r}")
            if "1" in fields[:2] and (fields[7], int(fields[8])) not in skip:
                left, right, diff, stat_threshold = (float(fields[k]) for k in (2, 3, 5, 6))
                verdict = "changed" if fields[0] == "1" else "unstable"
                unstable.append({"test": fields[7], "query_index": int(fields[8]), "verdict": verdict, "left": left,
                                 "right": right, "diff": diff, "stat_threshold": stat_threshold})

    for (test, query_index), (reference, tested) in sorted(series.items()):
        times = [t for _, t in sorted(tested)]
        if (
            (test, query_index) in skip
            or (tests_only and reference)
            or len(times) < RUN_TREND_MIN_RUNS
            or statistics.median(times) <= 0
        ):
            continue
        spread = statistics.pstdev(times) / statistics.median(times)
        if spread > UNSTABLE_MAX_RELATIVE_STDDEV:
            unstable.append(
                {"test": test, "query_index": query_index, "spread": spread, "tested": times, "same_code": tests_only}
            )
    return sorted(unstable, key=lambda q: (q["test"], q["query_index"]))


def cleanup_user_files(db_dirs):
    # Tests can write into user_files (INSERT INTO FUNCTION file(...)) and nothing else removes those files.
    # drop_query only drops tables. Keep the symlinks made in Configure, remove everything else.
    for db_dir in db_dirs:
        user_files = Path(db_dir) / "user_files"
        if not user_files.is_dir():
            continue
        for entry in user_files.iterdir():
            # Dataset files are hardlinked from db_path and must outlive the tests.
            if (Path(db_path) / "user_files" / entry.name).exists():
                continue
            if entry.is_symlink():
                continue
            if entry.is_dir():
                shutil.rmtree(entry)
            else:
                entry.unlink()


def rerun_changed_tests(tests, deadline, pr_number, clear_s3):
    """Rerun `tests` ({name: query indexes}) up to CHANGED_TEST_RERUNS times each, round-robin, while a rerun fits before
    `deadline`, with the tested build on both servers, both started from a copy of the tested server's data.

    Returns `({(rerun, test): raw file, or None if the rerun failed}, {(rerun, test, query_index, server): the set of
    SelectedPartsTotal of its measured runs})`."""
    rerun_dir = f"{perf_wd}/rerun"
    estimates = {}
    if Path(f"{perf_wd}/wall-clock-times.tsv").is_file():
        for fields in (line.split("\t") for line in Path(f"{perf_wd}/wall-clock-times.tsv").read_text().splitlines()):
            if len(fields) == 2 and _TSV_FLOAT_RE.fullmatch(fields[1]):
                estimates[fields[0]] = float(fields[1])

    def fits(test):
        return time.monotonic() + estimates.get(test, 60) <= deadline

    reruns, parts = {}, {}
    if not any(map(fits, tests)):
        return reruns, parts
    # Like compare.sh's restart, without a shell: `pkill -f` would match the shell's command line and kill it.
    while subprocess.run(["pkill", "-f", "clickhouse-serv"], check=False).returncode == 0:
        time.sleep(1)
    shutil.rmtree(rerun_dir, ignore_errors=True)
    for side in ("left", "right"):
        db = f"{rerun_dir}/{side}/db"
        Shell.check(f"mkdir -p {rerun_dir}/{side}/coordination && cp -al {perf_right}/db {db}", strict=True, verbose=True)
        # Each server creates its own system tables, as Configure leaves them out of db0.
        Shell.check(
            f"rm -rf {db}/preprocessed_configs {db}/data/system {db}/metadata/system {db}/metadata/system.sql {db}/status",
            strict=True,
            verbose=True,
        )
    rerun_dbs = [f"{rerun_dir}/{side}/db" for side in ("left", "right")]
    # The report's confirmation reruns leave the files tests write, which `cp -al` would share between the servers.
    cleanup_user_files(rerun_dbs)

    def clear_object_store():
        if clear_s3 and not s3_service.clear_write_namespaces():
            raise RuntimeError("the S3 cleanup before a rerun failed")

    clear_object_store()
    servers = [
        CHServer(is_left=True, binary=f"{perf_right}/clickhouse-server", path=f"{rerun_dir}/left"),
        CHServer(is_left=False, path=f"{rerun_dir}/right"),
    ]
    try:
        for server in servers:
            if not server.start():
                raise RuntimeError(f"the {server.name} server for the reruns did not start")
        failed = set()
        for rerun in range(CHANGED_TEST_RERUNS):
            results_path = f"{rerun_dir}/run{rerun}"
            os.makedirs(results_path, exist_ok=True)
            for test in sorted(tests):
                if test in failed or not fits(test):
                    continue
                starts = [
                    Shell.get_output(f'clickhouse-client --port {s.port} --query "SELECT now64(6)"', strict=True)
                    for s in servers
                ]
                CHServer.run_test(
                    f"./tests/performance/{test}.xml",
                    max_queries=0,
                    pr_number=pr_number,
                    results_path=results_path,
                    binaries=(f"{perf_right}/clickhouse", f"{perf_right}/clickhouse"),
                    profile_seconds=0,
                    queries_to_run=tests[test],
                    time_limit=max(1, deadline - time.monotonic()),
                )
                cut = time.monotonic() >= deadline
                cleanup_user_files(rerun_dbs)
                clear_object_store()
                raw = f"{results_path}/{test}-raw.tsv"
                if Path(f"{results_path}/{test}-err.log").exists() or not Path(raw).is_file():
                    if cut:
                        # Cut by the deadline: not a verdict on the test.
                        return reruns, parts
                    reruns[rerun, test] = None
                    failed.add(test)
                    continue
                partial = [line.split("\t")[1] for line in Path(raw).read_text().splitlines() if line.startswith("partial\t")]
                if partial:
                    # perf.py measures a query that fails on the first server on the other one only.
                    Path(f"{results_path}/{test}-err.log").write_text(
                        f"query {', '.join(partial)} failed on the left server of the rerun (rerun/left/server.log in "
                        "the job's logs) and ran on the right one only\n"
                    )
                    reruns[rerun, test] = None
                    failed.add(test)
                    continue
                reruns[rerun, test] = raw
                for server_index, (server, start) in enumerate(zip(servers, starts)):
                    Shell.check(f'clickhouse-client --port {server.port} --query "SYSTEM FLUSH LOGS"', strict=True)
                    rows = Shell.get_output(
                        f"clickhouse-client --port {server.port} --query "
                        + quote(
                            "SELECT query_id, sum(ProfileEvents['SelectedPartsTotal']) FROM system.query_log "
                            f"WHERE type = 'QueryFinish' AND event_time_microseconds >= '{start}' "
                            f"AND startsWith(query_id, '{test}.query') GROUP BY query_id FORMAT TSV"
                        ),
                        strict=True,
                    )
                    for query_id, value in (row.split("\t") for row in rows.splitlines()):
                        match = re.fullmatch(rf"{re.escape(test)}\.query(\d+)\.run\d+", query_id)
                        if match:
                            parts.setdefault((rerun, test, int(match.group(1)), server_index), set()).add(int(value))
    finally:
        for server in servers:
            if hasattr(server, "proc"):
                server.terminate()
    return reruns, parts


def rerun_statistics(path, left, right):
    """The report's `(diff, stat_threshold)` of a query with these run times on the two servers (eqmed.sql)."""
    with open(path, "w", encoding="utf-8") as f:
        for version, times in enumerate((left, right)):
            f.writelines(f"test\t0\t0\t{version}\t[{t!r}]\n" for t in times)
    out = subprocess.run(
        [
            "clickhouse-local", "--file", path,
            "--structure", "test text, query text, run int, version UInt8, metrics Array(float)",
            "--query", (Path(__file__).resolve().parent / "scripts/perf/eqmed.sql").read_text(),
            *REPORT_LOCAL_QUERY_SETTINGS, *REPORT_LOCAL_SERVER_SETTINGS,
        ],
        capture_output=True, text=True, check=True,
    ).stdout
    fields = out.rstrip("\n").split("\t")
    # l, r, diff, stat_threshold (one element each: one metric), test, query
    values = [json.loads(fields[k]) for k in (2, 3)] if len(fields) == 6 else []
    if [len(v) for v in values] != [1, 1]:
        raise ValueError(f"unexpected eqmed.sql output: {out!r}")
    return values[0][0], values[1][0]


def rerun_error(log):
    """The error of a failed rerun in its err log: the first `DB::Exception:` message (the log goes on with its C++
    stack), else the last line, at most 300 characters."""
    lines = [line.rstrip() for line in log.splitlines() if line.strip()]
    for line in lines:
        if "DB::Exception:" in line:
            return line[line.index("DB::Exception:"):].removesuffix(" Stack trace:")[:300]
    return lines[-1].strip()[:300] if lines else "no error output"


def find_rerun_unstable_queries(workdir, reruns, parts):
    """The queries of the reruns (see `rerun_changed_tests`) that the report would mark changed or unstable in
    RERUN_MIN_FLAGGED reruns, or show as changed in a rerun where the two servers read different numbers of parts, each
    the same on all runs of the server; and the failed reruns. A dict per entry in (test, query_index) order.

    Raises on a row of `report/thresholds.tsv` of a rerun test that does not parse."""
    tests = {test for _, test in reruns}
    path = f"{workdir}/report/thresholds.tsv"
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    if rows[:1] != [["test", "query_index", "changed_threshold", "unstable_threshold", "query_display_name"]]:
        raise ValueError(f"unexpected header of [{path}]: {rows[:1]!r}")
    thresholds = {}
    for fields in rows[2:]:
        if not fields or fields[0] not in tests:
            continue
        if len(fields) != 5 or not _TSV_UINT_RE.fullmatch(fields[1]) or not all(
            _TSV_FLOAT_RE.fullmatch(fields[k]) for k in (2, 3)
        ):
            raise ValueError(f"unexpected row in [{path}]: {fields!r}")
        thresholds[fields[0], int(fields[1])] = (float(fields[2]), float(fields[3]))

    found, runs = [], {}
    for (rerun, test), raw in sorted(reruns.items()):
        if raw is None:
            err = Path(f"{workdir}/rerun/run{rerun}/{test}-err.log")
            found.append({"test": test, "rerun": rerun, "error": rerun_error(err.read_text() if err.is_file() else "")})
            continue
        with open(raw, encoding="utf-8", newline="") as f:
            for fields in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
                if fields and fields[0] == "query":
                    row = _parse_query_run(fields)
                    if row is None:
                        raise ValueError(f"unexpected row in [{raw}]: {fields!r}")
                    runs.setdefault((test, row[0], rerun), ([], []))[row[1]].append(row[3])
    jobs = {key: times for key, times in runs.items() if all(times)}
    os.makedirs(f"{workdir}/rerun/stats", exist_ok=True)
    with ThreadPoolExecutor(os.cpu_count()) as pool:
        stats = dict(zip(jobs, pool.map(
            lambda key: rerun_statistics(f"{workdir}/rerun/stats/{key[0]}-{key[1]}-{key[2]}.tsv", *jobs[key]), jobs
        )))

    for test, query_index in sorted({key[:2] for key in stats}):
        changed_threshold, unstable_threshold = thresholds.get(
            (test, query_index), (REPORT_CHANGED_FLOOR, REPORT_UNSTABLE_FLOOR)
        )
        judged = []
        for (t, q, rerun), (diff, stat_threshold) in sorted(stats.items()):
            if (t, q) != (test, query_index):
                continue
            left, right = (parts.get((rerun, test, query_index, server), set()) for server in (0, 1))
            shown = abs(diff) > changed_threshold - REPORT_SHOW_MARGIN and abs(diff) >= stat_threshold
            judged.append({
                "diff": diff,
                "stat_threshold": stat_threshold,
                "flagged": (abs(diff) > changed_threshold and abs(diff) >= stat_threshold)
                or stat_threshold > unstable_threshold,
                "parts": (min(left), min(right)) if shown and len(left) == len(right) == 1 and left != right else None,
            })
        if sum(r["flagged"] for r in judged) >= RERUN_MIN_FLAGGED or any(r["parts"] for r in judged):
            found.append({"test": test, "query_index": query_index, "reruns": judged,
                          "changed_threshold": changed_threshold, "unstable_threshold": unstable_threshold})
    return sorted(found, key=lambda q: (q["test"], q.get("query_index", -1), q.get("rerun", -1)))


def changed_tests_gate(info, test_files, workdir, same_build, end=None, needs_s3=False):
    """The checks of the tests this PR adds or changes in this shard: queries whose time keeps growing with each run,
    and unstable queries, also when rerun with the tested build on both servers. `same_build` is whether the reference
    is a performance reference build of the sources of the tested master commit; the reruns end before `end`, and
    `needs_s3` is whether the job runs the job-local object store.
    Returns `(fail, message suffix, Check Results children)`."""
    changed_files = info.get_changed_files()
    if changed_files is None:
        print("WARNING: the changed files are unknown, not checking the tests this PR adds or changes")
        info.add_workflow_warning(
            "Performance comparison: the changed files are unknown, so the tests this PR adds or changes were not checked"
        )
        return False, "", []
    try:
        names = {
            name.removesuffix(".xml")
            for name in test_discovery.changed_tests(changed_files, "./tests/performance/")
            if name in test_files
        }
        trends, unstable, rerun_unstable = [], [], []
        if names:
            query_runs = read_query_runs(f"{workdir}/analyze/query-runs.tsv", names)
            read_only = read_read_only_queries(f"{workdir}/analyze/read-only-queries.tsv", names)
            trends = find_run_trends(query_runs, read_only)
            # A PR that changes only tests, compared with a build made like its own, runs the same code on both servers.
            tests_only = same_build and all(f.removeprefix("./").startswith("tests/") for f in changed_files)
            # Then a rise on the tested server alone is its own drift.
            if tests_only:
                trends = [t for t in trends if t["reference_rises"]]
            unstable = find_unstable_queries(
                workdir, query_runs, names, tests_only, {(t["test"], t["query_index"]) for t in trends}
            )
            to_rerun = {}
            for test in sorted(names):
                indexes = sorted(q for t, q in query_runs if t == test)
                if indexes and not Path(f"{workdir}/{test}-err.log").exists():
                    to_rerun[test] = indexes
            if to_rerun:
                deadline = time.monotonic() + CHANGED_TEST_RERUN_BUDGET_SEC
                reruns, parts = rerun_changed_tests(
                    to_rerun, deadline if end is None else min(deadline, end), info.pr_number, needs_s3
                )
                done = {test: sum(t == test for _, t in reruns) for test in to_rerun}
                failed_tests = {test for (_, test), raw in reruns.items() if raw is None}
                short = [
                    f"{test} {done[test]}/{CHANGED_TEST_RERUNS}"
                    for test in sorted(to_rerun)
                    if test not in failed_tests and done[test] < CHANGED_TEST_RERUNS
                ]
                if short:
                    print(f"WARNING: the time budget cut the reruns short: {', '.join(short)}")
                    info.add_workflow_warning(
                        f"Performance comparison: the time budget allowed fewer than {CHANGED_TEST_RERUNS} reruns with "
                        f"the tested build on both servers of: {', '.join(short)}"
                    )
                flagged = {(q["test"], q["query_index"]) for q in trends + unstable}
                rerun_unstable = [
                    q
                    for q in (find_rerun_unstable_queries(workdir, reruns, parts) if reruns else [])
                    if (q["test"], q.get("query_index")) not in flagged
                ]
    except Exception as e:
        traceback.print_exc()
        return True, f"; could not check the queries of the tests this PR adds or changes: {e}", []
    if not trends and not unstable and not rerun_unstable:
        return False, "", []

    def series(times):
        return ", ".join(f"{t:.4g}" for t in times)

    children = [
        Result(
            name=f"Query {t['test']} #{t['query_index']} time keeps growing with each run",
            status=Result.Status.FAIL,
            info=(
                f"Run times on the tested server, s: {series(t['tested'])}"
                + (f"; on the reference server: {series(t['reference'])}" if t["reference"] else "")
                + f". Correlation of run number and time {t['corr']:.2f}, last run / first run {t['growth']:.2f} "
                f"(the check fails above {RUN_TREND_MIN_CORR} and {RUN_TREND_MIN_GROWTH}). Usually each run reads "
                "what the previous runs changed, for example a table or file that grows; make every run do the same "
                'work. See "Queries whose time keeps growing with each run" in tests/performance/README.md.'
            ),
            links=[RUN_TREND_README],
        )
        for t in trends
    ]
    for q in unstable:
        if "verdict" in q:
            name = f"Query {q['test']} #{q['query_index']} is unstable"
            text = (
                "This pull request changes only tests, so both servers run the same code, yet the report marks the "
                f"query {q['verdict']}: median time {q['left']:.4g} s on the reference server, {q['right']:.4g} s on "
                f"the tested one, relative difference {q['diff']:+.3f}, randomization threshold "
                f"{q['stat_threshold']:.3f}."
            )
        else:
            name = f"Query {q['test']} #{q['query_index']} time varies too much from run to run"
            why = (
                "The query ran only on the tested server (it failed on the reference server), so the report does not "
                "compare it"
                if q["same_code"]
                else "The two servers do not run the same build"
            )
            text = (
                f"Run times on the tested server, s: {series(q['tested'])}; their standard deviation is "
                f"{q['spread']:.0%} of their median (the check fails above {UNSTABLE_MAX_RELATIVE_STDDEV:.0%}). "
                f"{why}, so the test is judged by its runs on the tested server; after the merge both servers of "
                "master run this code, so the query would vary as much on both."
            )
        text += (
            " Usually the query runs for a few milliseconds or waits for something besides its own work, such as "
            'Keeper or the network; make each run do more work. See "Unstable queries in a new or changed test" in '
            "tests/performance/README.md."
        )
        children.append(Result(name=name, status=Result.Status.FAIL, info=text, links=[UNSTABLE_README]))
    see_readme = ' See "Unstable queries in a new or changed test" in tests/performance/README.md.'
    for q in rerun_unstable:
        if "error" in q:
            name = f"Test {q['test']} failed when rerun with the tested build on both servers"
            text = (
                f"The test ran in this job, but its rerun {q['rerun'] + 1} with the tested build on both servers "
                f"failed: {q['error'].rstrip('.')}. A rerun runs the test again on the tables the job left on the "
                "tested server, so its drop queries must drop everything it creates (perf.py runs them before the "
                "setup too)." + see_readme
            )
        elif any(r["parts"] for r in q["reruns"]):
            name = f"Query {q['test']} #{q['query_index']} reads a different part layout on each server"
            layouts = [r for r in q["reruns"] if r["parts"]]
            text = (
                f"In {len(layouts)} of {len(q['reruns'])} reruns with the tested build on both servers, the servers "
                "read a different number of parts for the query and the report would show the difference ("
                + "; ".join(
                    f"{r['parts'][0]} and {r['parts'][1]} parts, relative difference {r['diff']:+.3f}" for r in layouts
                )
                + f"; the report shows a change above {q['changed_threshold'] - REPORT_SHOW_MARGIN:.2f}). The part "
                "layout the setup leaves depends on timing, for example on merges that run during an INSERT of the "
                "setup; stop the merges of the table before the INSERT." + see_readme
            )
        else:
            name = f"Query {q['test']} #{q['query_index']} is unstable with the tested build on both servers"
            text = (
                f"The job reran the test {len(q['reruns'])} times with the tested build on both servers; in "
                f"{sum(r['flagged'] for r in q['reruns'])} of them the report would mark the query changed or unstable "
                f"(the check fails at {RERUN_MIN_FLAGGED}): relative differences "
                + ", ".join(f"{r['diff']:+.3f}" for r in q["reruns"])
                + ", randomization thresholds "
                + ", ".join(f"{r['stat_threshold']:.3f}" for r in q["reruns"])
                + f" (changed above {q['changed_threshold']:.2f}, unstable above {q['unstable_threshold']:.2f}). Both "
                "servers ran the same code, so master would flag the query as often. Usually the query runs for a few "
                "milliseconds or waits for something besides its own work, such as Keeper or the network; make each "
                "run do more work." + see_readme
            )
        children.append(Result(name=name, status=Result.Status.FAIL, info=text, links=[UNSTABLE_README]))
    for child in children:
        print(f"{child.name}: {child.info}")
    suffix = ""
    if trends:
        subject = "1 query" if len(trends) == 1 else f"{len(trends)} queries"
        suffix += f"; the time of {subject} of the tests this PR adds or changes keeps growing with each run"
    if unstable:
        subject = "1 query" if len(unstable) == 1 else f"{len(unstable)} queries"
        suffix += f"; {subject} of the tests this PR adds or changes {'is' if len(unstable) == 1 else 'are'} unstable"
    rerun_queries = [q for q in rerun_unstable if "error" not in q]
    if rerun_queries:
        subject = "1 query" if len(rerun_queries) == 1 else f"{len(rerun_queries)} queries"
        suffix += (
            f"; {subject} of the tests this PR adds or changes {'is' if len(rerun_queries) == 1 else 'are'} unstable "
            "with the tested build on both servers"
        )
    rerun_failed = len(rerun_unstable) - len(rerun_queries)
    if rerun_failed:
        subject = "1 test" if rerun_failed == 1 else f"{rerun_failed} tests"
        suffix += f"; {subject} this PR adds or changes failed when rerun with the tested build on both servers"
    return True, suffix, children


# Outcomes of fetching one previous result artifact from S3.
FETCH_OK = "ok"
FETCH_MISSING = "missing"
FETCH_ERROR = "error"


def fetch_prev_master_result(link):
    """Fetch a previous run's `result_*.json` from S3.

    Returns `(FETCH_OK, body)` for an existing object, `(FETCH_MISSING, None)`
    when the object does not exist, and `(FETCH_ERROR, None)` for a transport
    failure. The distinction matters: a missing object usually means the commit
    never ran this job (see `classify_missing_prev_master_run`), while a timeout
    or a TLS error says nothing about the commit, and silently treating it as a
    miss would compare the current run against an older baseline.

    Note that the bucket denies `s3:ListBucket`, so S3 answers `403` instead of
    `404` for a key that does not exist - both codes mean "missing" here."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        body_file = Path(tmp_dir) / "result.json"
        http_code = Shell.get_output(
            f"curl -s --compressed --max-time 60 -o {body_file} "
            f'-w "%{{http_code}}" "{link}"'
        ).strip()
        # `Shell.get_output` returns an empty string when curl exits non-zero,
        # and curl reports "000" when no response was received at all.
        if http_code in ("", "000"):
            print(f"WARNING: transport failure while fetching [{link}]")
            return FETCH_ERROR, None
        if http_code in ("403", "404"):
            return FETCH_MISSING, None
        if http_code != "200":
            print(f"WARNING: unexpected HTTP {http_code} for [{link}]")
            return FETCH_ERROR, None
        return FETCH_OK, body_file.read_text(encoding="utf-8")


# Why one commit's missing `result_*.json` is skipped and another one's stops
# the walk. `MASTER_RUN_NEVER_SCHEDULED` means this job provably never started
# at that commit, so the commit carries no measurement to miss and the walk may
# continue to an older one. `MASTER_RUN_INCOMPLETE` means it did start (or was
# scheduled) and simply has no result to read: continuing past it would compute
# the delta across that commit's changes too, which is exactly the stale-baseline
# attribution the delta gate exists to avoid.
MASTER_RUN_NEVER_SCHEDULED = "never_scheduled"
MASTER_RUN_INCOMPLETE = "incomplete"

# The workflow-level praktika report of a master run, which lists every job of
# that run with its status. `check_ci.py` reads the same object.
MASTER_WORKFLOW_RESULT_FILE = "result_masterci.json"


def master_report_link(sha, file_name):
    """Link to a report file published by `MasterCI` at master commit `sha`."""
    prefix = _Environment.get_s3_prefix_static(
        pr_number=0, branch="master", sha=sha, workflow_name="MasterCI"
    )
    return f"https://{S3_REPORT_BUCKET_HTTP_ENDPOINT}/{prefix}/{file_name}"


def master_job_status(job_name, sha):
    """The status of `job_name` in the `MasterCI` run of master commit `sha`.

    Returns `(FETCH_MISSING, None)` when `sha` has no `MasterCI` run,
    `(FETCH_ERROR, None)` when its report cannot be fetched or parsed,
    `(FETCH_OK, None)` when that run did not schedule the job, and
    `(FETCH_OK, <status>)` otherwise."""
    link = master_report_link(sha, MASTER_WORKFLOW_RESULT_FILE)
    state, out = fetch_prev_master_result(link)
    if state == FETCH_ERROR:
        print(f"WARNING: failed to fetch the master workflow report [{link}]")
    if state != FETCH_OK:
        return state, None
    try:
        jobs = json.loads(out).get("results") or []
    except Exception:
        print(f"WARNING: failed to parse the master workflow report [{link}]")
        return FETCH_ERROR, None
    for job in jobs:
        if isinstance(job, dict) and job.get("name") == job_name:
            return FETCH_OK, job.get("status") or ""
    return FETCH_OK, None


def master_job_build_inputs_digest(job_name, sha):
    """The builder image digest and the sources part of the praktika digest that the `MasterCI`
    run of master commit `sha` recorded for `job_name`, with the states of `master_job_status`.
    The job digest does not include the image; its dropped last part hashes the job config,
    which depends on the runner."""
    link = master_report_link(sha, MASTER_WORKFLOW_RESULT_FILE)
    state, out = fetch_prev_master_result(link)
    if state != FETCH_OK:
        return state, None
    try:
        config_link = next(
            (
                job_link
                for job in json.loads(out).get("results") or []
                if job.get("name") == Settings.CI_CONFIG_JOB_NAME
                for job_link in job.get("links") or []
                if job_link.endswith("/workflow_config_masterci.json")
            ),
            None,
        )
    except Exception:
        print(f"WARNING: failed to parse the master workflow report [{link}]")
        return FETCH_ERROR, None
    if not config_link:
        return FETCH_OK, None
    state, out = fetch_prev_master_result(config_link)
    if state != FETCH_OK:
        return state, None
    try:
        config = json.loads(out)
        digest = (config.get("digest_jobs") or {}).get(job_name)
        image = (config.get("digest_dockers") or {}).get(PERFORMANCE_REFERENCE_BUILD_IMAGE)
    except Exception:
        print(f"WARNING: failed to parse the master workflow config [{config_link}]")
        return FETCH_ERROR, None
    if not isinstance(digest, str) or not digest or not isinstance(image, str) or not image:
        return FETCH_OK, None
    return FETCH_OK, f"{image}-{digest.rsplit('-', 1)[0]}"


def classify_missing_prev_master_run(job_name, sha):
    """Tell whether this job was ever scheduled at master commit `sha`, given
    that its `result_*.json` is missing there.

    A missing result is the common case rather than an anomaly, and it is not a
    symptom of a broken run:

      * `MasterCI` is a push-triggered workflow, and master commits land
        seconds apart, so a single push event covers a batch of commits and the
        workflow runs on the head of the batch only. The other commits of the
        batch have no `MasterCI` run at all, hence no report object either.
      * `MasterCI` sets `enable_job_filtering_by_changes`, so even when it does
        run, a commit that touches nothing the perf job depends on gets it
        `SKIPPED` ("Not affected by the changed files and not required").

    Both are `MASTER_RUN_NEVER_SCHEDULED`: no measurement was taken and none
    ever will be, so the walk has to look further back or the delta gate would
    be unusable on the majority of master runs.

    Everything else is `MASTER_RUN_INCOMPLETE`: the job is `PENDING`/`RUNNING`
    and its result is still to come, it was `DROPPED`, it reached a terminal
    status without publishing a result, or the report itself cannot be fetched
    or parsed. Those all stop the walk, and the caller falls back to the
    absolute gate for this one run - the next master run finds this run's own
    result and gets its delta back."""
    state, status = master_job_status(job_name, sha)
    if state == FETCH_MISSING:
        print(f"INFO: master commit {sha} has no {MASTER_WORKFLOW_RESULT_FILE}")
        return MASTER_RUN_NEVER_SCHEDULED
    if state == FETCH_ERROR:
        return MASTER_RUN_INCOMPLETE
    if status is None:
        print(f"INFO: [{job_name}] is not part of the master run of {sha}")
        return MASTER_RUN_NEVER_SCHEDULED
    if status == Result.Status.SKIPPED:
        print(f"INFO: [{job_name}] was skipped at master commit {sha}")
        return MASTER_RUN_NEVER_SCHEDULED
    print(
        f"WARNING: [{job_name}] at master commit {sha} is {status} but "
        "published no result"
    )
    return MASTER_RUN_INCOMPLETE


def find_prev_master_slower_count(job_name, commits, release_base_sha):
    """Find the "slower" query count reported by the most recent valid run of
    this job on a predecessor master commit. Returns (count, sha), or
    (None, None) when no usable previous run is found and the caller has to
    fall back to the absolute gate.

    The walk stops - rather than skipping to an older commit - as soon as a
    predecessor is found whose result cannot be used as a baseline: a
    transport failure, a malformed body, a non-summary message (errors,
    sentinels like "No status in report."), a run measured against a different
    release baseline, or a run that was scheduled but has no result yet
    (`MASTER_RUN_INCOMPLETE`). Skipping such a commit would silently compare
    the current run against an older one, so red would no longer blame the
    commit that introduced the regression.

    `commits` on master runs is `master_track_commits_sha`, the first-parent
    chain of master recorded by the `store_data` hook. A missing result on that
    chain is not by itself a sign of a broken predecessor - most master commits
    never run this job at all - so each missing result is classified by
    `classify_missing_prev_master_run` and only a provably never-scheduled one
    is skipped. The walk has no cutoff: truncating the list could exhaust it
    before reaching the previous run that did measure this job."""
    result_file_name = f"result_{Utils.normalize_string(job_name)}.json"
    for sha in commits:
        link = master_report_link(sha, result_file_name)
        state, out = fetch_prev_master_result(link)
        if state == FETCH_MISSING:
            if classify_missing_prev_master_run(job_name, sha) == MASTER_RUN_INCOMPLETE:
                return None, None
            continue
        if state == FETCH_ERROR:
            return None, None
        try:
            prev_message = json.loads(out).get("info", "")
        except Exception:
            print(f"WARNING: failed to parse previous run result [{link}]")
            return None, None
        prev_message = prev_message.lower()
        if not prev_message or not is_perf_summary_message(prev_message):
            print(
                f"WARNING: previous run result for {sha} is not a usable perf "
                f"summary: {prev_message!r}"
            )
            return None, None
        prev_release_base = parse_release_base(prev_message)
        if not prev_release_base or not release_base_sha.startswith(prev_release_base):
            print(
                f"WARNING: previous run {sha} was measured against release "
                f"baseline {prev_release_base!r}, not {release_base_sha!r}"
            )
            return None, None
        return parse_slower_count(prev_message), sha
    return None, None


def read_ci_checks_results(path):
    """Parse `ci-checks.tsv` (TSVWithNamesAndTypes).

    Returns `(results, malformed, complete)`:
      - `results`: valid `Result` rows;
      - `malformed`: number of rows skipped because they were cut short;
      - `complete`: whether both header lines AND at least one data row were
        present, i.e. whether the file is worth importing at all. A file with no
        data row is necessarily truncated: compare.sh's `upload_results` unions
        an unconditional single-row summary select into every `ci-checks.tsv`,
        so a run that legitimately produced only the two header lines does not
        exist.

    Never raises. compare.sh writes this file last, so a failure there (most
    often a full disk) leaves an arbitrary byte prefix. Raising here would kill
    the job before praktika uploads the artifacts, which is the failure this
    parser exists to remove, so every shape of prefix is tolerated: a cut inside
    a multi-byte character (hence the lenient decode, as in
    `stress_job.read_test_results`), a cut header line (fewer field names than a
    data row has cells), and a cut data row (`csv.DictReader` fills the missing
    fields with `restval`, i.e. `None`).
    """
    results = []
    malformed = 0
    # Decode leniently: a byte prefix of a UTF-8 file can end inside a
    # multi-byte sequence, which a strict decode rejects.
    with open(path, "rb") as descriptor:
        content = descriptor.read().decode("utf-8", errors="replace")
    lines = content.split("\n")
    # A complete file is newline-terminated: compare.sh writes it through a
    # ClickHouse `File(TSVWithNamesAndTypes)` table, which terminates every row.
    # So a non-empty trailing fragment is a line cut mid-write, and nothing in
    # it can be trusted - not even the fields that happen to be present, since a
    # number cut after its first digits still parses.
    cut_line = lines.pop()
    # Column names, column types, and at least the summary row compare.sh always
    # emits: anything shorter is a prefix, not a completed run.
    if len(lines) < 3:
        return results, malformed, False
    if cut_line:
        malformed += 1
    header = lines[0].strip().split("\t")
    reader = csv.DictReader(lines[2:], delimiter="\t", fieldnames=header)
    for row in reader:
        name = row.get("test_name")
        if name == "":
            # The summary row carries the report message, not a test case.
            continue
        if (
            name is None
            or row.get("test_status") is None
            or row.get("test_duration_ms") is None
            # Require every column, not only the three consumed ones: a row
            # missing any field was cut short.
            or any(row.get(field) is None for field in header)
        ):
            malformed += 1
            continue
        try:
            duration = float(row["test_duration_ms"]) / 1000
        except (TypeError, ValueError):
            malformed += 1
            continue
        results.append(
            Result(name=name, status=row["test_status"], duration=duration)
        )
    return results, malformed, True


def import_ci_checks_results(path, results, target_name=CIDB_TEST_CASES_RESULT_NAME):
    """Import `ci-checks.tsv` rows into the `target_name` sub-result.

    Returns True when the file was importable. A file with no data row at all -
    empty, or only the header lines - is reported and left unimported. That
    distinction is a diagnostic one, not a data-preserving one: the target
    is built by `Result.from_commands_run`, which takes no `results=`
    argument, so its row list is empty either way and there is nothing an
    empty assignment could destroy. A file that lost individual rows still
    imports the intact ones and reports how many it skipped, because degrading
    beats dying. An absent file is the atomic publish's own failure signal -
    `upload_results` deliberately leaves the final path missing when the write
    fails - so it must warn here rather than reach `open`, whose
    `FileNotFoundError` would escape `main()` and kill the job before praktika
    uploads the artifacts.
    """
    if not Path(path).is_file():
        print("WARNING: compare.sh did not generate ci-checks.tsv file")
        return False
    test_results, malformed, complete = read_ci_checks_results(path)
    if not complete:
        print("WARNING: ci-checks.tsv is empty or truncated - skipping test case import")
        return False
    if malformed:
        print(f"WARNING: ci-checks.tsv had {malformed} malformed row(s) - skipped")
    target = next((r for r in results if r.name == target_name), None)
    if target is None:
        print(f"WARNING: no [{target_name}] sub-result to import ci-checks.tsv into")
        return False
    target.results = test_results
    return True


def _perf_client(port):
    return (
        f"clickhouse-client --port {port} "
        "--max_memory_usage 30G --max_memory_usage_for_user 30G "
        "--max_estimated_execution_time 0 --max_execution_time 1800 --receive_timeout 1800"
    )


def remove_outdated_parts(client, table, timeout=120):
    # A cleanup thread that finds little to remove sleeps up to max_cleanup_delay_period (300 s); START CLEANUP wakes it.
    database, name = table.split(".")
    # `_state` also lists the parts being deleted, which `active = 0` does not.
    query = f"SELECT count() FROM system.parts WHERE database = '{database}' AND table = '{name}' AND _state != 'Active'"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        Shell.check(f'{client} --query "SYSTEM START CLEANUP {table}"', strict=True)
        time.sleep(1)
        if Shell.get_output_or_raise(f'{client} --query "{query}"') == "0":
            return
    raise RuntimeError(f"remove_outdated_parts: the replaced parts of {table} are still on disk after {timeout}s")


def rebuild_table(port, source, destination):
    # Re-insert an attached dataset through the running server so its parts are
    # written by that server's own binary and settings (sparse columns,
    # statistics, mark format) instead of the frozen tarball format, then
    # OPTIMIZE FINAL back to a single part matching the original layout. INSERT
    # is what recomputes serialization from the data; a bare OPTIMIZE would
    # inherit the source parts' serialization, so it cannot replace the insert.
    # For an in-place rebuild the fresh copy is built under a temporary name and
    # swapped in with RENAME.
    client = _perf_client(port)
    if Shell.get_output(f'{client} --query "EXISTS TABLE {source}"').strip() != "1":
        # A missing source is only expected for the cross-name rebuild
        # (datasets.hits_v1 -> test.hits) retried after a previous run already
        # built the destination and dropped the source. Everywhere else a
        # missing source means the dataset failed to attach: fail closed, so the
        # completion marker is never written for a table that was not rebuilt.
        if source != destination and Shell.get_output(f'{client} --query "EXISTS TABLE {destination}"').strip() == "1":
            print(f"rebuild_table: {source} already consumed into {destination}, skipping")
            return
        raise RuntimeError(f"rebuild_table: source {source} is not attached")
    insert_settings = "enable_filesystem_cache_on_write_operations=0, max_insert_threads=16"
    target = f"{destination}_rebuild" if source == destination else destination
    # Drop any leftover target from an interrupted previous run before rebuilding.
    Shell.check(f'{client} --query "DROP TABLE IF EXISTS {target} SYNC"', strict=True, verbose=True)
    Shell.check(f'{client} --query "CREATE TABLE {target} AS {source}"', strict=True, verbose=True)
    # OPTIMIZE FINAL's wait for in-flight merges is bounded by this table setting, not by the
    # client timeouts above, and its 120s default is shorter than one full merge of these datasets.
    Shell.check(f'{client} --query "ALTER TABLE {target} MODIFY SETTING lock_acquire_timeout_for_background_operations = 600"', strict=True, verbose=True)
    # Variable granularity would make the merged part's granules follow how the parallel INSERT split the
    # rows, which differs between the two servers; a constant one gives both the same layout.
    Shell.check(f'{client} --query "ALTER TABLE {target} MODIFY SETTING use_const_adaptive_granularity = 1"', strict=True, verbose=True)
    # Parts replaced by merges would otherwise stay on disk for 8 minutes, taking the space of the tests that start meanwhile.
    Shell.check(f'{client} --query "ALTER TABLE {target} MODIFY SETTING old_parts_lifetime = 0"', strict=True, verbose=True)
    Shell.check(f'{client} --query "INSERT INTO {target} SELECT * FROM {source} SETTINGS {insert_settings}"', strict=True, verbose=True)
    # A timed-out OPTIMIZE FINAL is a no-op that still exits 0, so without optimize_throw_if_noop
    # the swap below can run on a table whose parts are still being merged.
    Shell.check(f'{client} --query "OPTIMIZE TABLE {target} FINAL SETTINGS optimize_throw_if_noop = 1, optimize_skip_merged_partitions = 1"', strict=True, verbose=True)
    remove_outdated_parts(client, target)
    # The merged part keeps its granules; the reset keeps `CREATE TABLE ... AS` clones on the default.
    Shell.check(f'{client} --query "ALTER TABLE {target} RESET SETTING use_const_adaptive_granularity, old_parts_lifetime"', strict=True, verbose=True)
    if target != destination:
        old = f"{destination}_old"
        Shell.check(f'{client} --query "DROP TABLE IF EXISTS {old} SYNC"', strict=True, verbose=True)
        Shell.check(f'{client} --query "RENAME TABLE {destination} TO {old}, {target} TO {destination}"', strict=True, verbose=True)
        Shell.check(f'{client} --query "DROP TABLE {old} SYNC"', strict=True, verbose=True)
    else:
        Shell.check(f'{client} --query "DROP TABLE {source} SYNC"', strict=True, verbose=True)


def rewrite_table(port, table):
    # Same purpose as rebuild_table, in one pass over the data. Only for a table attached as a single part
    # with stored counts of default values: REWRITE PARTS chooses the serialization of each column from
    # these counts, and keeps the number of parts, the part type and the mark format.
    client = _perf_client(port)
    if Shell.get_output(f'{client} --query "EXISTS TABLE {table}"').strip() != "1":
        raise RuntimeError(f"rewrite_table: {table} is not attached")
    # See rebuild_table for both settings.
    Shell.check(f'{client} --query "ALTER TABLE {table} MODIFY SETTING use_const_adaptive_granularity = 1, old_parts_lifetime = 0"', strict=True, verbose=True)
    Shell.check(f'{client} --query "ALTER TABLE {table} REWRITE PARTS SETTINGS mutations_sync = 1"', strict=True, verbose=True)
    remove_outdated_parts(client, table)
    Shell.check(f'{client} --query "ALTER TABLE {table} RESET SETTING use_const_adaptive_granularity, old_parts_lifetime"', strict=True, verbose=True)


def rebuild_database(port, database):
    # Rebuild every table of the database in place. Each table ends as one part.
    client = _perf_client(port)
    tables = Shell.get_output(f'{client} --query "SHOW TABLES FROM {database}"', strict=True).split()
    if not tables:
        raise RuntimeError(f"rebuild_database: no tables in {database}")
    # An interrupted rebuild_table leaves <table>_rebuild and <table>_old behind.
    # Rebuilding <table> drops them, and fails if <table> itself is missing.
    names = sorted({table.removesuffix("_rebuild").removesuffix("_old") for table in tables})
    for table in names:
        rebuild_table(port, f"{database}.{table}", f"{database}.{table}")


POPULATE_DONE_MARKER = "test._populate_done"

# The MergeTree datasets are attached to `Atomic` databases (the default engine), so that their
# tables have UUIDs like the tables of a real server, which the columns cache, for one, needs.
# The tarballs hold them in the `Ordinary` layout: data/<db>/<table>/ and metadata/<db>/<table>.sql.
# Configure moves both into this directory under user_files (see stage_datasets), where nothing
# loads them at startup, and attach_datasets attaches every table with `ATTACH TABLE ... FROM`,
# which moves its data directory into the store of the database. All of it is renames within the
# hardlinked copy of db0 of one server: nothing is copied, and db0 is not modified.
DATASETS_STAGING_DIR = "perf_datasets"


def stage_datasets(server_db):
    """Move the extracted datasets of one server (`server_db` is its `db` directory) to the staging directory."""
    data = Path(server_db) / "data"
    metadata = Path(server_db) / "metadata"
    staging = Path(server_db) / "user_files" / DATASETS_STAGING_DIR
    if not data.is_dir():
        return
    for database_dir in sorted(data.iterdir()):
        database = database_dir.name
        if database == "system" or not database_dir.is_dir():
            continue
        (staging / database).mkdir(parents=True, exist_ok=True)
        for table_dir in sorted(database_dir.iterdir()):
            table_metadata = metadata / database / f"{table_dir.name}.sql"
            # A data directory without metadata cannot be attached: fail rather than test without the table.
            if not table_metadata.is_file():
                raise RuntimeError(f"stage_datasets: no metadata {table_metadata} for {table_dir}")
            table_dir.rename(staging / database / table_dir.name)
            table_metadata.rename(staging / database / f"{table_dir.name}.sql")
        database_dir.rmdir()
        # The database is created by attach_datasets, with the default engine.
        (metadata / f"{database}.sql").unlink(missing_ok=True)
        if (metadata / database).is_dir():
            shutil.rmtree(metadata / database)


def create_iceberg_databases(port, server_path, with_s3_read_dataset):
    """Create the Iceberg datasets as databases on one server, so tests read tpch_ice10.<table> with no create_query of their own."""
    client = _perf_client(port)
    queries = iceberg_database_queries(server_path)
    if with_s3_read_dataset:
        queries += s3_service.iceberg_s3_database_queries()
    for query in queries:
        Shell.check(f"{client} --query {quote(query)}", strict=True, verbose=True)


def attach_datasets(port, server_db):
    """Attach the staged datasets of one server, see DATASETS_STAGING_DIR. Re-entrant: an attached table is skipped.

    The staged definition of a table is removed once it is attached, so a retry never attaches it again:
    populate_data may have consumed the table since (datasets.hits_v1 is rebuilt into test.hits and dropped),
    and attaching its definition again would create an empty table, as its data directory is gone.
    """
    client = _perf_client(port)
    staging = Path(server_db) / "user_files" / DATASETS_STAGING_DIR
    if not staging.is_dir():
        return
    for database_dir in sorted(p for p in staging.iterdir() if p.is_dir()):
        database = database_dir.name
        Shell.check(f'{client} --query "CREATE DATABASE IF NOT EXISTS {database}"', strict=True, verbose=True)
        for table_metadata in sorted(database_dir.glob("*.sql")):
            table = table_metadata.stem
            attach_query_file = table_metadata.with_suffix(".attach")
            if Shell.get_output(f'{client} --query "EXISTS TABLE {database}.{table}"').strip() == "1":
                # Attached by a previous run that was interrupted before it removed the staged definition.
                print(f"attach_datasets: {database}.{table} is already attached, skipping")
                table_metadata.unlink()
                attach_query_file.unlink(missing_ok=True)
                continue
            # `ATTACH TABLE ... FROM` creates a missing data directory instead of failing: fail rather than
            # test with an empty table.
            if not (database_dir / table).is_dir():
                raise RuntimeError(f"attach_datasets: no data directory {database_dir / table} for {table_metadata}")
            # `ATTACH TABLE <table>` with the definition, as written by an `Ordinary` database, becomes
            # `ATTACH TABLE <database>.<table> FROM '<data directory>'` with the same definition.
            query, count = re.subn(
                r"^ATTACH TABLE\s+(`[^`]+`|\w+)",
                lambda m: f"ATTACH TABLE {database}.{m.group(1)} FROM '{DATASETS_STAGING_DIR}/{database}/{table}/'",
                table_metadata.read_text(),
                count=1,
            )
            if count != 1:
                raise RuntimeError(f"attach_datasets: unexpected table definition in {table_metadata}")
            attach_query_file.write_text(query)
            Shell.check(f"{client} --queries-file {quote(str(attach_query_file))}", strict=True, verbose=True)
            table_metadata.unlink()
            attach_query_file.unlink()


def populate_data(port):
    # Rebuild the datasets on one server, sequentially: the inserts share the
    # per-user memory limit (~28GiB).
    # A dedicated marker table is created only after all tables are
    # rebuilt: it is the "done" signal for the re-entrant restart() skip. Table
    # existence cannot serve as the marker, because the in-place *_single tables
    # already exist (attached from the tarball) before they are rebuilt.
    client = f"clickhouse-client --port {port}"
    if Shell.get_output(f'{client} --query "EXISTS TABLE {POPULATE_DONE_MARKER}"').strip() == "1":
        print(f"populate_data: server {port} already populated, skipping")
        return
    Shell.check(f'{client} --query "CREATE DATABASE IF NOT EXISTS test"', strict=True, verbose=True)
    # The hits, tpch and tpcds datasets are rebuilt.
    # The values dataset keeps its tarball parts.
    rewrite_table(port, "default.hits_10m_single")
    rewrite_table(port, "default.hits_100m_single")
    # The parts of hits_v1 have no stored counts of default values.
    rebuild_table(port, "datasets.hits_v1", "test.hits")
    rebuild_database(port, "tpch10")
    rebuild_database(port, "tpcds")
    Shell.check(f'{client} --query "CREATE TABLE {POPULATE_DONE_MARKER} (done UInt8) ENGINE = Log"', strict=True, verbose=True)


def populate_data_both(left_port, right_port, with_s3_read_dataset):
    # Populate both servers in parallel. Each writes its own parts, so a PR that
    # changes a write-time default is reflected only on the right (patched) side.
    errors = []

    def run(port, server_path):
        try:
            attach_datasets(port, f"{server_path}/db")
            create_iceberg_databases(port, server_path, with_s3_read_dataset)
            populate_data(port)
        except Exception as e:  # noqa: BLE001
            print(f"populate_data failed on port {port}: {e}")
            errors.append(e)

    threads = [Thread(target=run, args=args) for args in ((left_port, perf_left), (right_port, perf_right))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return not errors


def main():

    args = parse_args()
    test_options = [to.strip() for to in args.test_options.split(",")]
    batch_num, total_batches = 1, 1
    compare_against_master = False
    compare_against_release = False
    for test_option in test_options:
        if "/" in test_option:
            batch_num, total_batches = map(int, test_option.split("/"))
        if "master_head" in test_option:
            compare_against_master = True
        elif "release_base" in test_option:
            compare_against_release = True

    nightly = "nightly" in test_options
    global TABLE_ENGINE
    TABLE_ENGINE = next((option for option in test_options if option in TABLE_ENGINES), None)
    if TABLE_ENGINE:
        # compare.sh reruns flagged queries to confirm them: with the same tables.
        os.environ["CHPC_TABLE_ENGINE"] = TABLE_ENGINE
    batch_num -= 1
    assert 0 <= batch_num < total_batches and total_batches >= 1

    assert (
        compare_against_master or compare_against_release
    ), "test option: head_master or release_base must be selected"
    # `release_base` replaces the tests with their vintage of the release branch point.
    assert not (TABLE_ENGINE and compare_against_release), "the Iceberg configuration runs in master_head mode only"

    info = Info()
    # Before any stage: a job without a usable timeout fails now, not after the benchmarks.
    end = job_end(info) if compare_against_master and not info.is_local_run else None
    tests_end = None if nightly or end is None else end - TESTS_END_RESERVE_SEC
    reference_chain = []
    same_build = False

    # Read before any stage, so that a resume attributes the same commits.
    if nightly:
        tested_sha = get_binary_commit_sha(f"{args.ch_path}/clickhouse")
        reference_sha = get_binary_commit_sha(args.reference_path)
    else:
        tested_sha = info.sha

    if args.reference_path:
        link_for_ref_ch = ""
    elif Utils.is_arm():
        if compare_against_master:
            link_for_ref_ch, reference_chain, same_build = find_prev_build(info, "build_arm_release")
            assert link_for_ref_ch, "reference clickhouse build has not been found"
        elif compare_against_release:
            link_for_ref_ch = find_base_release_build(info, "build_arm_release")
            assert link_for_ref_ch, "reference clickhouse build has not been found"
        else:
            assert False
    elif Utils.is_amd():
        if compare_against_master:
            link_for_ref_ch, reference_chain, same_build = find_prev_build(info, "build_amd_release")
            assert link_for_ref_ch, "reference clickhouse build has not been found"
        elif compare_against_release:
            link_for_ref_ch = find_base_release_build(info, "build_amd_release")
            assert link_for_ref_ch, "reference clickhouse build has not been found"
        else:
            assert False
    else:
        Utils.raise_with_error("Unknown processor architecture")

    use_latest_master = info.is_local_run and link_for_ref_ch.startswith(
        LATEST_MASTER_BUILD_PREFIX
    )
    if use_latest_master:
        reference_warning = LOCAL_REFERENCE_FALLBACK_WARNING
    else:
        reference_warning = stale_reference_warning(reference_chain)

    if compare_against_release:
        print("It's a comparison against latest release baseline")
        print(
            "Unshallow and Checkout on baseline sha to drop new queries that might be not supported by old version"
        )
        reference_sha = info.get_kv_data("release_branch_base_sha_with_predecessors")[0]
        Shell.check(
            f"git rev-parse --is-shallow-repository | grep -q true && git fetch --unshallow --prune --no-recurse-submodules --filter=tree:0 origin {info.git_branch} ||:",
            verbose=True,
        )
        # The test definitions must stay at the reference vintage (an old server cannot run new
        # queries), but their runner `perf.py` is driven by this job and must match its version.
        Shell.check(
            f"rm -rf ./tests/performance && git checkout {reference_sha} ./tests/performance"
            " && git checkout HEAD -- ./tests/performance/scripts/perf.py",
            verbose=True,
            strict=True,
        )

    test_keyword = args.test
    selection_path = Path(temp_dir) / "performance_selection.json"
    # A pull request runs every query of the tests it adds or changes.
    all_query_tests = set(test_discovery.changed_tests(info.get_changed_files() or [], "./tests/performance/")) if info.pr_number > 0 else set()
    selection_result = None
    do_not_cache = False

    # Selected up front (after the release_base vintage checkout above): Configure needs the list for the S3 decision.
    test_files = test_discovery.list_test_files("./tests/performance/")
    if nightly:
        test_files.remove("calibration.xml")
    # TODO: in PRs filter test files against changed files list if only tests has been changed
    if test_keyword:
        test_files = [file for file in test_files if test_keyword in file]
    elif TABLE_ENGINE:
        # Round-robin over the tests the rewrite applies to, also in the nightly run: the placement of
        # `NIGHTLY_PERF_PLACEMENT` balances the `long` tests, which this configuration does not run.
        skip_list = test_discovery.iceberg_skip_list("./tests/performance/")
        changed_files = info.get_changed_files() if info.pr_number > 0 else None
        changed_tests = test_discovery.changed_iceberg_tests(changed_files or [], "./tests/performance/")
        if changed_tests and not test_discovery.iceberg_code_changed(changed_files):
            # The pull request changes only performance tests: check that they run in this configuration.
            # Every job runs them all, there are few.
            print(f"Only the added or changed tests: {changed_tests}")
            test_files = changed_tests
        else:
            test_files = [
                file
                for file in test_files
                if test_discovery.test_runs_with_table_engine(f"./tests/performance/{file}", skip_list)
            ][batch_num::total_batches]
    elif nightly:
        # This job, the last test option: `N/M`, or the name of an extra job (`NIGHTLY_PERF_PLACEMENT`).
        job = test_options[-1]
        print(f"Placed tests absent at this commit: {[file for file in NIGHTLY_PERF_PLACEMENT if file not in test_files]}")
        pinned = [file for file in test_files if NIGHTLY_PERF_PLACEMENT.get(file) == job]
        if "/" in job:
            # Slice before removing the pinned tests, so that pinning one test does not move the others.
            test_files = [file for file in test_files[batch_num::total_batches] if file not in NIGHTLY_PERF_PLACEMENT] + pinned
        else:
            assert pinned, f"No test placed in the job `{job}` exists"
            test_files = pinned
    elif info.pr_number > 0 and compare_against_master and not info.is_local_run:
        from ci.jobs.scripts.find_tests import GitHubUnavailableError
        from ci.jobs.scripts.performance_selection import (
            full_suite_reason,
            load_perf_prehook_selection,
            pr_shards,
        )
        from ci.praktika.cidb import CIDBTimeoutError

        assert total_batches == pr_shards(
            info, test_options[0]
        ), "Performance shard count differs from the selected run mode"
        reason = full_suite_reason(info, test_options[0])
        if reason:
            selection = {"mode": "full", "reason": reason, "selected": test_files}
            test_files = test_files[batch_num::total_batches]
        else:
            # The selection ran host-side in the `perf_select_tests_hook` pre-hook,
            # where the privileged CIDB connection is reachable; read its result
            # here instead of resolving the secret in the container.
            try:
                placement, selection_diagnostics = load_perf_prehook_selection()
                test_files = placement[batch_num]
                all_query_tests = set(test_files)
            except (CIDBTimeoutError, GitHubUnavailableError) as error:
                message = f"Performance tests were not run: test selection unavailable: {error}"
                info.add_workflow_warning(message)
                skipped = Result.create_from(status=Result.Status.SKIPPED, info=message)
                skipped.set_comment("Test selection unavailable, rerun to test")
                skipped.complete_job(do_not_cache=True)
                return
            except Exception as error:
                # An unavailable coverage source must not silently turn this
                # into an expensive full run or a successful empty selection.
                selection_path.parent.mkdir(parents=True, exist_ok=True)
                selection_path.write_text(
                    json.dumps(getattr(error, "selection_diagnostics", {}), indent=2) + "\n"
                )
                Result.create_from(
                    status=Result.Status.ERROR,
                    info=f"{error}\n{traceback.format_exc()}",
                    files=[str(selection_path)],
                ).complete_job()
                return
            selection = {"mode": "selected", **selection_diagnostics}
            # The selected tests and their shard placement come from CIDB, which the job digest does not cover.
            do_not_cache = True
        selection.update(
            shard=batch_num + 1,
            shards=total_batches,
            shard_tests=test_files,
            run_all_queries=sorted(all_query_tests & set(test_files)),
        )
        selection_path.parent.mkdir(parents=True, exist_ok=True)
        selection_path.write_text(json.dumps(selection, indent=2) + "\n")
        selection_result = Result(
            name="Performance test selection",
            status=Result.Status.OK,
            info=f"{selection['mode']}: {len(test_files)} tests on this shard",
            files=[str(selection_path)],
        )
        if not test_files:
            selection_result.info = "No selected tests assigned to this shard"
            Result.create_from(results=[selection_result]).complete_job(do_not_cache=do_not_cache)
            return
    else:
        test_files = test_files[batch_num::total_batches]
    if nightly and not TABLE_ENGINE:
        # Every measured host runs the yardstick first. Not in the Iceberg configuration: it
        # creates no table, so it would measure nothing of the configuration.
        test_files.insert(0, "calibration.xml")
    print(f"Job Batch: [{batch_num}/{total_batches}]")
    print(f"Test Files ({len(test_files)}): [{test_files}]")
    assert test_files

    # Test metadata keeps S3 off for old release_base vintages and shards without S3 tests.
    # PR and master shards list the `long` tests too but skip them.
    run_paths = [f"./tests/performance/{file}" for file in test_files]
    if not nightly:
        run_paths = [path for path in run_paths if not test_discovery.test_is_long(path)]
    s3_paths = [path for path in run_paths if test_discovery.test_requires_s3(path)]
    # Every test of `iceberg_s3` writes its tables into the job-local object store.
    needs_s3 = bool(s3_paths) or TABLE_ENGINE == "iceberg_s3"
    needs_s3_read_dataset = any(map(test_discovery.test_requires_read_dataset, run_paths))
    needs_iceberg_read_dataset = needs_s3_read_dataset or any(
        map(test_discovery.test_requires_local_read_dataset, run_paths)
    )
    needs_s3_public_data = nightly and any(map(test_discovery.test_requires_public_data, run_paths))
    needs_s3_catalog = nightly and any(map(test_discovery.test_requires_s3_catalog, run_paths))

    def prepare_s3():
        # Configure and stage re-entry must produce the same S3 endpoint; the fixtures are seeded only if tests follow.
        seed = JobStages.TEST in stages
        if not s3_service.ensure(f"{perf_wd}/s3_server.log"):
            return False
        if seed and needs_s3_read_dataset and not s3_service.seed_read_dataset(
            f"{db_path}/user_files/{s3_service.READ_DATASET_DIRECTORY}"
        ):
            return False
        if seed and needs_s3_public_data and not s3_service.seed_public_data(f"{perf_wd}/s3_public_data"):
            return False
        if seed and needs_s3_catalog and not s3_service.seed_catalog(local_command(f"{perf_right}/clickhouse")):
            return False
        if not s3_service.write_side_override(perf_left_config, "left"):
            return False
        return s3_service.write_side_override(perf_right_config, "right")

    ch_path = args.ch_path
    assert (
        Path(ch_path + "/clickhouse").is_file()
        or Path(ch_path + "/clickhouse").is_symlink()
    ), f"clickhouse binary not found in [{ch_path}]"

    stop_watch = Utils.Stopwatch()
    stages = list(JobStages)

    logs_to_attach = []
    report_files = [
        f"{temp_dir}/perf_wd/report.html",
        f"{temp_dir}/perf_wd/all-queries.html",
    ]

    stage = args.param or JobStages.INSTALL_CLICKHOUSE
    if stage:
        assert stage in JobStages, f"--param must be one of [{list(JobStages)}]"
        print(f"Job will start from stage [{stage}]")
        while stage in stages:
            stages.pop(0)
        stages.insert(0, stage)

    res = True
    results = [selection_result] if selection_result else []
    if reference_warning:
        results.append(
            Result(
                name="Reference baseline",
                status=Result.Status.OK,
                info=f"{reference_warning} Reference: {link_for_ref_ch}",
            )
        )

    # Fix the check start time once, for the whole job: the system log export,
    # `compare.sh` and the report uploads must all stamp the same run identity,
    # otherwise the exported `system.*_log` rows cannot be correlated with the
    # perf report of the same shard on `check_start_time`.
    os.environ.setdefault("CHPC_CHECK_START_TIMESTAMP", str(int(Utils.timestamp())))

    # add right CH location to PATH
    Utils.add_to_PATH(perf_right)
    # TODO:
    # Set python output encoding so that we can print queries with non-ASCII letters.
    # export PYTHONIOENCODING=utf-8

    if res and JobStages.INSTALL_CLICKHOUSE in stages:
        print("Install ClickHouse")
        commands = [
            f"mkdir -p {perf_right_config}",
            f"cp ./programs/server/config.xml {perf_right_config}",
            f"cp ./programs/server/users.xml {perf_right_config}",
            f"cp -r --dereference ./programs/server/config.d {perf_right_config}",
            f"cp ./tests/performance/scripts/config/config.d/*xml {perf_right_config}/config.d/",
            f"cp ./tests/config/config.d/top_level_domains_lists.xml {perf_right_config}/config.d/",
            f"cp -r ./tests/performance/scripts/config/users.d {perf_right_config}/users.d",
            f"cp -r ./tests/config/top_level_domains {perf_wd}",
            f"rm {perf_right_config}/config.d/storage_conf_local.xml",  # Avoid conflicts on the filesystem cache dirs
            # The reference (left) binary is the master build, which predates settings this PR adds to
            # keeper_port.xml and rejects them as UNKNOWN_SETTING, so it fails to start. Strip such
            # settings; both sides must share an identical config anyway, and their values are
            # irrelevant to query performance.
            f"sed -i '/<log_readahead_commit_window_bytes>/d' {perf_right_config}/config.d/keeper_port.xml",
            f"sed -i '/<changelog_prefill_next_file>/d' {perf_right_config}/config.d/keeper_port.xml",
            # The same for a feature flag of Keeper that the reference binary does not know:
            # it refuses to start with `Invalid feature flag defined in config for Keeper`.
            f"sed -i '/<increment>/d' {perf_right_config}/config.d/keeper_port.xml",
            f"chmod +x {ch_path}/clickhouse",
            # The reference build (left) is downloaded as a bare `clickhouse`
            # binary, but the patched build (right) was only symlinked under its
            # subcommand names below. Shell-script perf queries
            # (<query type="shell">) invoke the multi-call binary directly via
            # $CLICKHOUSE_BINARY / $CLICKHOUSE_LOCAL / $CLICKHOUSE_CLIENT, which
            # compare.sh builds from `right/clickhouse`; without this symlink
            # `right/clickhouse local` fails with "No such file or directory" and
            # the query is dropped from the comparison. Mirror the reference
            # layout so `right/clickhouse` exists too.
            f"ln -sf {ch_path}/clickhouse {perf_right}/clickhouse",
            f"ln -sf {ch_path}/clickhouse {perf_right}/clickhouse-server",
            f"ln -sf {ch_path}/clickhouse {perf_right}/clickhouse-local",
            f"ln -sf {ch_path}/clickhouse {perf_right}/clickhouse-client",
            f"ln -sf {ch_path}/clickhouse {perf_right}/clickhouse-keeper",
            "clickhouse-local --version",
        ]
        results.append(
            Result.from_commands_run(name="Install ClickHouse", command=commands)
        )
        res = results[-1].is_ok()

    # The AMD performance comparison must measure a ThinLTO (PGO/BOLT) `amd_release` binary.
    # A local run (`praktika run ... --pr N --sha SHA`) can download or be pointed at a
    # differently optimized binary. Comparing a non-ThinLTO binary with the ThinLTO
    # reference would report bogus changes, so refuse it, unless the run compares with its
    # own `--reference-path` binary or opts out with `--allow-non-thinlto`. This does not
    # depend on the stages: a run resumed at any stage
    # (`--param restart`) can measure the binary that was downloaded for it. Even the
    # `report` and `check_results` stages run the changed queries again to confirm them
    # (`confirm_changes` in `compare.sh`).
    if res and not args.reference_path and not args.allow_non_thinlto:
        link_flags = get_binary_link_flags(f"{ch_path}/clickhouse")
        results.append(
            Result(
                name="Tested binary is a ThinLTO build",
                status=Result.Status.OK if "-flto=thin" in link_flags else Result.Status.FAIL,
                info=f"LINK_FLAGS: {link_flags}"
                + ("" if "-flto=thin" in link_flags else "; pass --allow-non-thinlto to compare it anyway"),
            )
        )
        res = results[-1].is_ok()

    if not nightly:
        reference_sha = ""
    if res and JobStages.INSTALL_CLICKHOUSE_REFERENCE in stages:
        print("Install Reference")
        reference_source = Path(f"{perf_left}/reference-source.txt")
        # The latest-master URL is mutable: refresh it when entering the install
        # stage. Also invalidate a cached binary when the selected baseline changes.
        if (
            args.reference_path
            or use_latest_master
            or not Path(f"{perf_left}/.done").is_file()
            or not reference_source.is_file()
            or reference_source.read_text() != link_for_ref_ch
        ):
            commands = [
                f"mkdir -p {perf_left_config}",
                (
                    f"cp {args.reference_path} {perf_left}/clickhouse.download"
                    if args.reference_path
                    else f"wget -nv -O {perf_left}/clickhouse.download {link_for_ref_ch}"
                ),
                f"mv {perf_left}/clickhouse.download {perf_left}/clickhouse",
                f"chmod +x {perf_left}/clickhouse",
                f"cp -r ./tests/performance {perf_left}/",
                f"ln -sf {perf_left}/clickhouse {perf_left}/clickhouse-local",
                f"ln -sf {perf_left}/clickhouse {perf_left}/clickhouse-client",
                f"ln -sf {perf_left}/clickhouse {perf_left}/clickhouse-server",
                f"ln -sf {perf_left}/clickhouse {perf_left}/clickhouse-keeper",
            ]
            results.append(
                Result.from_commands_run(
                    name="Install Reference ClickHouse", command=commands
                )
            )
            res = results[-1].is_ok()
            if res:
                reference_source.write_text(link_for_ref_ch)
                Shell.check(f"touch {perf_left}/.done")
        if res and not nightly:
            reference_sha = Shell.get_output(
                f"{local_command(f'{perf_left}/clickhouse')} -q \"SELECT value FROM system.build_options WHERE name='GIT_HASH'\""
            )

    # Also on a resume: never attribute measurements to a different reference.
    if res and nightly:
        installed_sha = get_binary_commit_sha(f"{perf_left}/clickhouse")
        assert installed_sha == reference_sha, f"installed reference {installed_sha} is not --reference-path {reference_sha}"

    if res and TABLE_ENGINE:
        # The learned thresholds are those of the MergeTree tables on `MasterCI`.
        print(f"No historical thresholds for the {TABLE_ENGINE} configuration")
        Shell.check(f"touch {perf_wd}/historical-thresholds.tsv", verbose=True)
    elif res and not info.is_local_run:

        def prepare_historical_data():
            cidb = CIDBCluster(url=PLAY_CIDB_URL, user="", pwd="")
            if not cidb.is_ready():
                print(
                    "WARNING: CIDB is not ready, will proceed without historical thresholds"
                )
                info.add_workflow_warning(
                    "Performance comparison: CIDB is not reachable, the queries are "
                    "judged without their learned thresholds"
                )
                Shell.check(
                    f"touch {perf_wd}/historical-thresholds.tsv", verbose=True
                )
                return True
            # A read of the daily snapshot, about 7500 rows.
            result = cidb.do_select_query(
                query=GET_HISTORICAL_TRESHOLDS_QUERY,
                timeout=Settings.CI_DB_QUERY_TIMEOUT_SEC,
                retries=3,
            )
            if not result:
                print(
                    "WARNING: Failed to fetch historical thresholds, will proceed without them"
                )
                info.add_workflow_warning(
                    "Performance comparison: failed to fetch the learned per-query "
                    "thresholds, the queries are judged without them"
                )
                Shell.check(
                    f"touch {perf_wd}/historical-thresholds.tsv", verbose=True
                )
                return True
            with open(
                f"{perf_wd}/historical-thresholds.tsv", "w", encoding="utf-8"
            ) as f:
                f.write(result)

        results.append(
            Result.from_commands_run(
                name="Select historical data", command=prepare_historical_data
            )
        )
        res = results[-1].is_ok()
    elif info.is_local_run:
        print(
            "Skip historical data check for local runs to avoid dependencies on CIDB and secrets"
        )
        Shell.check(f"touch {perf_wd}/historical-thresholds.tsv", verbose=True)

    if res and JobStages.DOWNLOAD_DATASETS in stages:
        print("Download datasets")
        db_done = Path(f"{db_path}/.done").is_file()
        iceberg_dir = Path(db_path) / "user_files" / s3_service.READ_DATASET_DIRECTORY
        iceberg_done = Path(db_path) / f".{s3_service.READ_DATASET_DIRECTORY}.done"
        # Retry missing or partially extracted Iceberg fixtures in cached db0.
        if not db_done or (needs_iceberg_read_dataset and (not iceberg_dir.is_dir() or not iceberg_done.is_file())):
            Shell.check(f"mkdir -p {db_path}/data/default/", verbose=True)
            dataset_paths = PERFORMANCE_DATASETS
            if db_done:
                dataset_paths = {"tpch_ice10": dataset_paths["tpch_ice10"]}
            stop_watch = Utils.Stopwatch()
            errors = download_and_extract_datasets(dataset_paths.values(), db_path)
            res = not errors
            results.append(
                Result(
                    name="Download datasets",
                    status=Result.Status.OK if res else Result.Status.ERROR,
                    start_time=stop_watch.start_time,
                    duration=stop_watch.duration,
                    info="\n".join(errors),
                )
            )
            if res:
                iceberg_done.touch()
                if not db_done:
                    Shell.check(f"touch {db_path}/.done")

    if res and JobStages.CONFIGURE in stages:
        print("Configure")

        commands = [
            f"ls {db_path}/metadata",
            # Not to disable `text_log` - it is enabled (see
            # tests/performance/scripts/config/config.d/zzz-perf-comparison-tweaks-config.xml)
            # and exported - only to keep its default flush interval instead of
            # the shorter one this file sets.
            f"rm {perf_right_config}/config.d/text_log.xml ||:",
            # May slow down the server
            f"rm {perf_right_config}/config.d/memory_profiler.yaml ||:",
            f"rm {perf_right_config}/config.d/serverwide_trace_collector.xml ||:",
            f"rm {perf_right_config}/config.d/jemalloc_flush_profile.yaml ||:",
            f"rm -vf {perf_right_config}/config.d/keeper_max_request_size.xml",
            # backups disk uses absolute path, and this overlaps between servers, that could lead to errors
            f"rm {perf_right_config}/config.d/backups.xml ||:",
            # SSH config tries to bind a port not overridden per-server and may be unsupported by the reference binary
            f"rm {perf_right_config}/config.d/ssh.xml ||:",
            f"cp -rv {perf_right_config} {perf_left}/",
            # Make copies of the original db for both servers. Use hardlinks instead
            # of copying to save space. The datasets are attached as-is; each
            # server rewrites or re-inserts them on startup (see
            # populate_data), so the parts are written by that server's own
            # binary and settings instead of the frozen tarball format.
            f"rm -rf {perf_left}/db {perf_right}/db",
            f"rm -rf {db_path}/preprocessed_configs {db_path}/data/system {db_path}/metadata/system {db_path}/status",
            f"cp -al {db_path} {perf_left}/db ||:",
            f"cp -al {db_path} {perf_right}/db ||:",
            # The datasets are attached to `Atomic` databases after the servers start, see DATASETS_STAGING_DIR.
            lambda: stage_datasets(f"{perf_left}/db"),
            lambda: stage_datasets(f"{perf_right}/db"),
            # Each server bootstraps its own (embedded, non-replicated) keeper, so
            # an empty storage dir is enough.
            f"mkdir -p {perf_left}/coordination {perf_right}/coordination",
            # Symlink user_files from the repository into both servers' user_files directories
            f'for f in ./tests/performance/user_files/*; do [ -e "$f" ] || continue; ln -sf "$(readlink -f "$f")" {perf_left}/db/user_files/; ln -sf "$(readlink -f "$f")" {perf_right}/db/user_files/; done',
            # On x86_64, cap max_threads at the number of pinned physical
            # cores (must run after the right->left config copy above).
            write_max_threads_override,
            # Same: the CI Logs cluster must be in the config of both servers.
            create_log_export_configs,
        ]
        if TABLE_ENGINE:
            commands.append(write_iceberg_profile_override)

        if needs_s3:
            commands.append(prepare_s3)
        else:
            print(
                "No selected test uses the job-local S3 endpoint - skip its provisioning"
            )
        results.append(Result.from_commands_run(name="Configure", command=commands))
        res = results[-1].is_ok()

    if res and needs_s3 and JobStages.CONFIGURE not in stages and any(
        stage in stages for stage in (JobStages.RESTART, JobStages.TEST, JobStages.REPORT)
    ):
        results.append(
            Result.from_commands_run(
                name="Restore S3 endpoint",
                command=[prepare_s3],
            )
        )
        res = results[-1].is_ok()

    leftCH = CHServer(is_left=True, nightly=nightly)
    rightCH = CHServer(is_left=False, nightly=nightly)
    log_export_servers = (("left", leftCH), ("right", rightCH))

    if res and JobStages.RESTART in stages:
        print("Start Servers")

        match_reference_debug_info()

        def restart_ch1():
            res_ = leftCH.start()
            return res_

        def restart_ch2():
            res_ = rightCH.start()
            return res_

        commands = [
            restart_ch1,
            restart_ch2,
        ]
        if NO_ASLR_PREFIX:
            commands.append(
                f"python3 {Path(__file__).resolve().parent}/scripts/perf/check_executable_base.py {perf_left}/db {perf_right}/db"
            )
        results.append(Result.from_commands_run(name="Start", command=commands))
        # TODO : check datasets are loaded:
        print(
            leftCH.ask(
                "select * from system.tables where database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
            )
        )
        print(leftCH.ask("select * from system.build_options"))
        print(
            rightCH.ask(
                "select * from system.tables where database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
            )
        )
        print(rightCH.ask("select * from system.build_options"))
        res = results[-1].is_ok()
        if not res:
            logs = []
            if Path(rightCH.log_file).is_file():
                logs.append(rightCH.log_file)
            if Path(leftCH.log_file).is_file():
                logs.append(leftCH.log_file)
            results[-1].set_files(logs)

    if res and JobStages.RESTART in stages and not info.is_local_run:
        # After both servers are up and before anything is measured: from here
        # on their system log records are picked up by the export views, and
        # kept locally until the Export system logs stage below.
        results.append(
            Result.from_commands_run(
                name="Start system log export",
                command=start_log_export,
                command_args=[log_export_servers, nightly],
                with_info=True,
            )
        )

    if res and JobStages.RESTART in stages:
        print("Populate datasets")

        def populate():
            return populate_data_both(
                CHServer.LEFT_SERVER_PORT, CHServer.RIGHT_SERVER_PORT, needs_s3_read_dataset
            )

        results.append(Result.from_commands_run(name="Populate", command=[populate]))
        res = results[-1].is_ok()

    if res and JobStages.TEST in stages:
        print("Tests")
        # test_files was selected at the start of the job, where the S3 provisioning decision needs it.

        # A local rerun reuses perf_wd for downloaded datasets. The report scans
        # all *-raw.tsv and *-err.log files, including tests not selected this
        # time, so keep only results produced by this invocation.
        for pattern in ("*-raw.tsv", "*-err.log", "wall-clock-times.tsv"):
            for old_result in Path(perf_wd).glob(pattern):
                old_result.unlink()

        def run_tests():
            last_flush = time.monotonic()
            # Every query whose time changed gets about 10 seconds of profile runs. A change that moves
            # most queries (e.g. a new cache) would otherwise spend about an hour of the shard on profiles,
            # and the tests that do not fit before the job timeout would not run: profile only until the
            # budget is spent.
            profile_seconds_left = PROFILE_BUDGET_SEC
            for i, test in enumerate(test_files):
                time_limit = None if tests_end is None else tests_end - time.monotonic()
                if time_limit is not None and time_limit <= 0:
                    for not_run in test_files[i:]:
                        name = not_run.split("/")[-1].removesuffix(".xml")
                        with open(f"{perf_wd}/{name}-err.log", "w") as f:
                            f.write(f"{name}: not run, no time left before the job timeout\n")
                    break
                # Both servers store their data under perf_wd.
                print(f"Free disk space before {test}: {shutil.disk_usage(perf_wd).free / 2**30:.1f} GiB")
                clean, profile_total = CHServer.run_test(
                    "./tests/performance/" + test,
                    max_queries=0 if nightly or test in all_query_tests else 10,
                    pr_number=info.pr_number,
                    results_path=perf_wd,
                    long=nightly,
                    table_engine=TABLE_ENGINE,
                    time_limit=time_limit,
                    profile_seconds=10 if profile_seconds_left > 0 else 0,
                )
                profile_seconds_left -= profile_total
                cleanup_user_files((f"{perf_left}/db", f"{perf_right}/db"))
                writes_s3 = TABLE_ENGINE == "iceberg_s3" or (nightly and f"./tests/performance/{test}" in s3_paths)
                # After a complete teardown; a failed S3 cleanup is an error record and ends the batch, the report still runs.
                if clean and writes_s3 and not s3_service.clear_write_namespaces():
                    name = test.removesuffix(".xml")
                    with open(f"{perf_wd}/{name}-err.log", "a") as f:
                        f.write(f"{name}: S3 cleanup failed, stopping the batch\n")
                    clean = False
                if nightly and time.monotonic() - last_flush >= NIGHTLY_FLUSH_INTERVAL_SEC:
                    flush_log_export(log_export_servers)
                    last_flush = time.monotonic()
                if not clean:
                    break
            return True

        commands = [
            run_tests,
        ]
        results.append(
            Result.from_commands_run(name=CIDB_TEST_CASES_RESULT_NAME, command=commands)
        )
        res = results[-1].is_ok()

    if JobStages.EXPORT_LOGS in stages and not info.is_local_run:
        # Release the system log records the two servers accumulated while the
        # tests were running. Strictly after the Tests stage, so that sending
        # them does not affect the measurements, and before the Report stage,
        # which stops the servers (compare.sh::get_profiles). Runs even if the
        # tests failed - the logs are the most valuable then. Best effort: it
        # must never fail the job.
        results.append(
            Result.from_commands_run(
                name="Export system logs",
                command=export_system_logs,
                command_args=[log_export_servers, tests_end],
                with_info=True,
            )
        )

    # TODO: refactor to use native Praktika report from Result and remove
    if res and JobStages.REPORT in stages:
        print("Build Report")
        # While the servers are still running: compare.sh::get_profiles stops them.
        write_thread_stack_alignment(
            log_export_servers, f"{perf_wd}/thread-stack-alignment.tsv"
        )
        script_path = Shell.get_output(
            "readlink -f ./ci/jobs/scripts/perf/compare.sh", strict=True
        )

        Shell.check(f"{perf_left}/clickhouse --version  > {perf_wd}/left-commit.txt")
        if reference_warning:
            # Read the actual binary's identity, including when resuming at `report`.
            reference_sha = Shell.get_output(
                f"{local_command(f'{perf_left}/clickhouse')} -q \"SELECT value FROM system.build_options WHERE name='GIT_HASH'\""
            )
            with open(f"{perf_wd}/left-commit.txt", "a", encoding="utf-8") as reference:
                reference.write(
                    f"\nWARNING: {reference_warning}\nReference commit: {reference_sha}\n"
                )
        with open(f"{perf_wd}/run-warnings.tsv", "w", encoding="utf-8") as warnings:
            for warning in ([reference_warning] if reference_warning else []) + reference_timeout_warnings(perf_wd):
                warnings.write(warning + "\n")
        right_commit = f"echo tested binary commit {tested_sha}" if nightly else "git log -1 HEAD"
        Shell.check(f"{right_commit} > {perf_wd}/right-commit.txt")
        os.environ["CLICKHOUSE_PERFORMANCE_COMPARISON_CHECK_NAME_PREFIX"] = (
            Utils.normalize_string(info.job_name)
        )
        os.environ["CLICKHOUSE_PERFORMANCE_COMPARISON_CHECK_NAME"] = info.job_name
        # `CHPC_CHECK_START_TIMESTAMP` is initialized once at the start of the
        # job - do not reset it here, the export stage has already used it.

        # Local runs use PR_NUMBER=-1 as a sentinel. compare.sh formats the
        # generated ci-checks.tsv using UInt32, so use the master sentinel (0)
        # for this local-only report instead of passing a negative PR number.
        report_pr_number = 0 if info.is_local_run else info.pr_number
        # compare.sh counts `CHPC_CONFIRM_DEADLINE_SEC` from its own start, like `SECONDS`.
        confirm_deadline = (
            ""
            if end is None
            else f"CHPC_CONFIRM_DEADLINE_SEC={int(end - CONFIRM_END_RESERVE_SEC - time.monotonic())} "
        )
        commands = [
            f"PR_TO_TEST={report_pr_number} "
            f"SHA_TO_TEST={tested_sha} "
            f"{'CHPC_NIGHTLY=1 ' if nightly else ''}"
            f"{confirm_deadline}"
            "stage=get_profiles "
            f"{script_path}",
        ]

        results.append(
            Result.from_commands_run(
                name="Report",
                command=commands,
                workdir=perf_wd,
            )
        )

        # insert test cases result generated by legacy script as tsv file into praktika Result object - so that they are written into DB later
        import_ci_checks_results(f"{perf_wd}/ci-checks.tsv", results)

        res = results[-1].is_ok()

    # In `master_head` mode the dashboard gate runs after the report; give it a
    # budget to send the shard and read the verdict. The CIDB uploads no longer
    # gate the shard and move to the `perf_cidb_upload_hook` post-hook.
    dashboard_deadline = None
    if compare_against_master:
        budget = upload_budget(end)
        print(f"Dashboard gate budget: {budget:.0f}s")
        dashboard_deadline = time.monotonic() + budget

    if res and not info.is_local_run and JobStages.REPORT in stages:
        # Build the upload TSVs (they need `clickhouse-local`) and write the
        # manifest the `perf_cidb_upload_hook` post-hook replays into CIDB on the
        # host: the job container has no AWS access to the CIDB write secret. Best
        # effort - a failed upload does not fail the job, the gate judged the shard
        # from the measurements it sent the dashboard directly.
        def prepare_cidb_upload_manifest():
            prepare_cidb_uploads(
                info, reference_sha, tested_sha, compare_against_release, nightly
            )
            return True

        results.append(
            Result.from_commands_run(
                name="Prepare CIDB uploads",
                command=prepare_cidb_upload_manifest,
                with_info=True,
            )
        )

    # TODO: code to fetch status was taken from old script as is - status is to be correctly set in Test stage and this stage is to be removed!
    message = ""
    if res and JobStages.CHECK_RESULTS in stages:

        # Try to fetch status from the report.
        sw = Utils.Stopwatch()
        status = ""
        dashboard_regressions = []
        try:
            with open(f"{perf_wd}/report.html", "r", encoding="utf-8") as report_fd:
                report_text = report_fd.read()
                status_match = re.search("<!--[ ]*status:(.*)-->", report_text)
                message_match = re.search("<!--[ ]*message:(.*)-->", report_text)
            if status_match:
                status = status_match.group(1).strip()
            if message_match:
                message = message_match.group(1).strip()
            # TODO: Remove me, always green mode for the first time, unless errors
            status = Result.Status.OK
            if "errors" in message.lower():
                status = Result.Status.FAIL
            elif TABLE_ENGINE:
                # The dashboard and its history know the MergeTree tables only, see `get_results_arch`.
                print(f"{TABLE_ENGINE} configuration: no performance dashboard gate")
            elif nightly:
                print("Nightly run: no performance dashboard or delta gate")
            elif compare_against_release and message:
                # The release-base comparison is cumulative, so gate on the
                # delta against the previous master run instead of the
                # absolute count (see SLOWER_QUERIES_DELTA_FAIL_THRESHOLD).
                cur_slower = parse_slower_count(message.lower())
                release_base_sha = (
                    info.get_kv_data("release_branch_base_sha_with_predecessors")
                    or [""]
                )[0]
                prev_slower, prev_sha = (None, None)
                if release_base_sha:
                    # Record the baseline this count was measured against, so
                    # that the next master run can tell whether its own count
                    # is comparable (a release cut moves the baseline and
                    # resets the counts).
                    message += format_release_base_marker(release_base_sha)
                    prev_slower, prev_sha = find_prev_master_slower_count(
                        info.job_name,
                        info.get_kv_data("master_track_commits_sha") or [],
                        release_base_sha,
                    )
                if prev_slower is None:
                    print(
                        "WARNING: no usable previous master run found, "
                        "falling back to the absolute slower-count gate"
                    )
                    if too_many_slow(message.lower()):
                        status = Result.Status.FAIL
                else:
                    delta = cur_slower - prev_slower
                    message += (
                        f"; delta vs prev master run ({prev_sha[:8]}): {delta:+d}"
                    )
                    if delta > SLOWER_QUERIES_DELTA_FAIL_THRESHOLD:
                        status = Result.Status.FAIL
            elif info.is_local_run:
                print("Local run: skipping the performance dashboard gate")
            else:
                # `master_head` mode: the performance dashboard's verdict is the
                # gate. It judges every changed query on its raw samples and
                # master history, while a slower-count gate can only see how
                # many queries crossed their per-shard threshold: a single
                # 20x regression used to pass as "1 slower".
                try:
                    assert dashboard_deadline is not None
                    dashboard_regressions = perf_dashboard_gate(
                        info,
                        get_perf_arch(),
                        f"{perf_wd}/report/all-query-metrics.tsv",
                        raw_query_metrics_path,
                        reference_sha,
                        tested_sha,
                        dashboard_deadline,
                    )
                    dashboard_regressions = confirm_dashboard_regressions(
                        dashboard_regressions, info.pr_number, perf_wd, end
                    )
                    if get_perf_arch() == "amd":
                        blocking = [row for row in dashboard_regressions if not row["confirmation_passed"]]
                        notes = code_layout.branch_alias_notes(
                            perf_wd, [(row["test"], row["query_index"]) for row in blocking]
                        )
                        for row in blocking:
                            row["layout"] = notes.get((row["test"], row["query_index"]))
                except PerfDashboardUnavailable as e:
                    print(f"ERROR: {e}")
                    slower = shared = None
                    if info.pr_number > 0 and parse_slower_count(message.lower()):
                        slower = read_slower_queries(f"{perf_wd}/report/changed-perf.tsv")
                        if slower is not None:
                            shared = shared_slowdowns(slower, get_perf_arch(), info.pr_number)
                    status, suffix = judge_without_dashboard(message, e, slower, shared)
                    message += suffix
                except PerfDashboardError as e:
                    print(f"ERROR: {e}")
                    status = Result.Status.FAIL
                    message += f"; performance dashboard verdict unavailable: {e}"
                else:
                    blocking_count = sum(
                        not row["confirmation_passed"] for row in dashboard_regressions
                    )
                    if blocking_count:
                        status = Result.Status.FAIL
                    if dashboard_regressions:
                        message += (
                            f"; {blocking_count}/{len(dashboard_regressions)} dashboard "
                            "regression(s) remain blocking after confirmation"
                        )
            # TODO: Remove until here
        except Exception:
            traceback.print_exc()
            status = Result.Status.FAIL
            message = "Failed to parse the report."

        if not status:
            status = Result.Status.FAIL
            message = "No status in report."
        elif not message:
            status = Result.Status.FAIL
            message = "No message in report."
        changed_tests_children = []
        if compare_against_master and not nightly and not TABLE_ENGINE and info.pr_number > 0 and not info.is_local_run:
            changed_tests_fail, changed_tests_suffix, changed_tests_children = changed_tests_gate(
                info, test_files, perf_wd, same_build, end, needs_s3
            )
            if changed_tests_fail:
                status = Result.Status.FAIL
            message += changed_tests_suffix
        # Copy slower/unstable queries into Check Results so that Praktika
        # attaches per-query CIDB history links in the report.
        check_sub_results = build_dashboard_results_children(dashboard_regressions)
        check_sub_results += changed_tests_children
        # Find the "Tests" sub-result that holds per-query results
        tests_result = None
        for r in results:
            if r.name == CIDB_TEST_CASES_RESULT_NAME and r.results:
                tests_result = r
                break
        if tests_result:
            # CIDB exports the Tests subtree. Preserve dashboard-only failures
            # there too, so a later PR selection retains their owning XML tests.
            tests_result.results.extend(
                sub for sub in check_sub_results if sub.status == Result.Status.FAIL
            )
            # Always use master_head runs for the history query — they are
            # the stable baseline.  The CIDB check_name looks like
            # "Performance Comparison (arm_release, master_head, 1/6)".
            arch = get_perf_arch()
            dashboard_names = {sub.name for sub in check_sub_results}
            check_sub_results += [
                sub
                for sub in build_check_results_children(
                    tests_result, f"%Performance%{arch}%master_head%{TABLE_ENGINE or ''}%"
                )
                if sub.name not in dashboard_names
            ]

        results.append(
            Result(
                name="Check Results",
                status=status,
                info=message,
                duration=sw.duration,
                results=check_sub_results,
            )
        )

    # Only after Report: its confirm_changes step reruns flagged queries, which may read the object store.
    if needs_s3:
        s3_service.stop()

    files_to_attach = [str(selection_path)] if selection_path.is_file() else []
    if res:
        files_to_attach += logs_to_attach
    for report in report_files:
        if Path(report).exists():
            files_to_attach.append(report)

    # attach all logs with errors
    Shell.check(f"rm -f {perf_wd}/logs.tar.zst")
    Shell.check(
        f'cd {perf_wd} && find . -type f \( -name "*.log" -o -name "*.tsv" -o -name "*.txt" -o -name "*.rep" -o -name "*.svg" \) ! -path "*/db/*" !  -path "*/db0/*" ! -name "*-trace-log.tsv" -print0 | tar --null -T - -cf - | zstd -o ./logs.tar.zst',
        verbose=True,
    )
    if Path(f"{perf_wd}/logs.tar.zst").is_file():
        files_to_attach.append(f"{perf_wd}/logs.tar.zst")

    result = Result.create_from(
        results=results,
        stopwatch=stop_watch,
        files=files_to_attach + [f"{perf_wd}/report/all-query-metrics.tsv"],
        info=message,
    )
    if info.pr_number:
        dashboard_link = f"{PERF_DASHBOARD_URL}/runs?q={info.pr_number}"
    else:
        dashboard_link = (
            f"{PERF_DASHBOARD_URL}/runs?scope=master&q={(info.sha or '')[:12]}"
        )
    # The dashboard does not list nightly runs.
    if not nightly:
        result.set_label(
            "Performance dashboard",
            link=dashboard_link,
            hint="Combined performance dashboard for this run (all shards, amd + arm)",
        )
    result.complete_job(do_not_cache=do_not_cache)


if __name__ == "__main__":
    main()
