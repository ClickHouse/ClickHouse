#!/usr/bin/env python3

import argparse
import atexit
import decimal
import hashlib
import itertools
import json
import logging
import math
import os
import random
import re
import signal
import statistics
import string
import subprocess
import sys
import time
import traceback
import xml.etree.ElementTree as et
from concurrent.futures import ThreadPoolExecutor
from threading import Thread

import clickhouse_driver
from scipy import stats

logging.basicConfig(
    format="%(asctime)s: %(levelname)s: %(module)s: %(message)s", level="WARNING"
)

total_start_seconds = time.perf_counter()
stage_start_seconds = total_start_seconds


# Thread executor that does not hides exception that happens during function
# execution, and rethrows it after join()
class SafeThread(Thread):
    run_exception = None

    def run(self):
        try:
            super().run()
        except:
            self.run_exception = sys.exc_info()

    def join(self):
        super().join()
        if self.run_exception:
            raise self.run_exception[1]


def reportStageEnd(stage):
    global stage_start_seconds, total_start_seconds

    current = time.perf_counter()
    print(
        f"stage\t{stage}\t{current - stage_start_seconds:.3f}\t{current - total_start_seconds:.3f}"
    )
    stage_start_seconds = current


def tsv_escape(s):
    return (
        s.replace("\\", "\\\\")
        .replace("\t", "\\t")
        .replace("\n", "\\n")
        .replace("\r", "")
    )


def ch_median(times):
    """Median with ClickHouse medianExact semantics, to match the report
    (eqmed.sql): quantileExact returns sorted[floor(level * size)], so the
    median of an even-length array is the UPPER middle element."""
    s = sorted(times)
    return s[len(s) // 2]


# Enumerate all C(2k, k) balanced splits exactly up to this many runs per side
# (C(16, 8) = 12870); sample beyond that. The sample count matches eqmed.sql's
# numbers(10000) so the stop rule and the final report estimate the same
# quantile with the same resolution past the enumerable range.
MAX_EXACT_SPLIT_RUNS = 8
SAMPLED_SPLITS = 10000

# `ErrorCodes::TIMEOUT_EXCEEDED`, src/Common/ErrorCodes.cpp. Spelled out instead of
# read from `clickhouse_driver.errors.ErrorCodes`, whose contents vary by version.
TIMEOUT_EXCEEDED = 159
UNKNOWN_TABLE = 60
UNKNOWN_DATABASE = 81


def stat_threshold(left_times, right_times):
    """The relative noise threshold of this comparison, replicating the
    randomization test of the report (ci/jobs/scripts/perf/eqmed.sql):
    q99 of |median(A) - median(B)| over balanced splits of the pooled
    measurements, normalized by median(left). An observed relative difference
    is distinguishable from noise when it exceeds this threshold, so the
    threshold is the measurement precision reached so far.
    Returns None if it cannot be computed (no runs, or zero left median)."""
    k = min(len(left_times), len(right_times))
    if k == 0:
        return None
    left = left_times[:k]
    pooled = left + right_times[:k]
    median_left = ch_median(left)
    if median_left <= 0:
        return None
    mid = k // 2
    gaps = []
    if k <= MAX_EXACT_SPLIT_RUNS:
        for a_indexes in itertools.combinations(range(2 * k), k):
            a_set = set(a_indexes)
            a = sorted(pooled[i] for i in a_indexes)
            b = sorted(pooled[i] for i in range(2 * k) if i not in a_set)
            gaps.append(abs(a[mid] - b[mid]))
    else:
        indexes = list(range(2 * k))
        for _ in range(SAMPLED_SPLITS):
            random.shuffle(indexes)
            a = sorted(pooled[i] for i in indexes[:k])
            b = sorted(pooled[i] for i in indexes[k:])
            gaps.append(abs(a[mid] - b[mid]))
    gaps.sort()
    # quantileExact(0.99) semantics.
    q99 = gaps[min(int(0.99 * len(gaps)), len(gaps) - 1)]
    # floor to 3 decimals like eqmed.sql's floor(threshold / l, 3), so the
    # stop target and the reported stat_threshold round identically at the
    # tau boundary. The estimators target the same quantile of the same
    # balanced-split null; this exact enumeration is the deterministic
    # version of eqmed's 10,000 sampled shuffles (validated: 95.5% equal at
    # 3 decimals for k <= 8, the residual being the sampling jitter).
    return int(q99 / median_left * 1000) / 1000


parser = argparse.ArgumentParser(description="Run performance test.")
parser.add_argument(
    "--coverage-output",
    help="Collect per-query LLVM coverage into this directory instead of timings. "
    "Requires a single dedicated instrumented server; clears its coverage tables.",
)
parser.add_argument(
    "--coverage-warm-runs", type=int, default=1,
    help="Executions after the first execution in coverage mode (default 1).",
)
parser.add_argument(
    "--coverage-cleanup-only", action="store_true",
    help="Run only this XML's teardown on a restarted dedicated coverage server.",
)
# Explicitly decode files as UTF-8 because sometimes we have Russian characters in queries, and LANG=C is set.
parser.add_argument(
    "file",
    metavar="FILE",
    type=argparse.FileType("r", encoding="utf-8"),
    nargs=1,
    help="test description file",
)
parser.add_argument(
    "--host",
    nargs="*",
    default=["localhost"],
    help="Space-separated list of server hostname(s). Corresponds to '--port' options.",
)
parser.add_argument(
    "--port",
    nargs="*",
    default=[9000],
    help="Space-separated list of server port(s). Corresponds to '--host' options.",
)
parser.add_argument(
    "--user",
    default="default",
    help="Username for ClickHouse authentication.",
)
parser.add_argument(
    "--password",
    default="",
    help="Password for ClickHouse authentication.",
)
parser.add_argument(
    "--secure",
    action="store_true",
    help="Use SSL/TLS connection.",
)
parser.add_argument(
    "--binary",
    nargs="*",
    default=["clickhouse"],
    help="Space-separated list of clickhouse binary path(s), parallel to '--host'/'--port'. "
    'Used by shell-script queries (<query type="shell">) to build $CLICKHOUSE_BINARY, '
    "$CLICKHOUSE_LOCAL and $CLICKHOUSE_CLIENT for the corresponding server. "
    "A shorter list (e.g. a single value) is reused for every server.",
)
parser.add_argument(
    "--http-port",
    nargs="*",
    default=[8123],
    help="Space-separated list of HTTP port(s), parallel to '--host'/'--port'. "
    'Used by shell-script queries (<query type="shell">) to build $CLICKHOUSE_URL '
    "for the corresponding server. A shorter list is reused for every server.",
)
parser.add_argument(
    "--runs",
    type=int,
    default=None,
    help="Run every query at least this many times per server (the historical "
    "CHPC_RUNS knob). Only widens the adaptive policy: raises the minimum and "
    "the caps to fit, never lowers them; the --tau precision stop cannot end "
    "a query before the resulting minimum. Ignored when --min-runs is given. "
    "Unset by default: the adaptive policy decides.",
)
parser.add_argument(
    "--tau",
    type=float,
    default=0.08,
    help="Precision target: stop the measured runs of a query as soon as its "
    "noise threshold (stat_threshold of the report, the q99 relative "
    "median gap under balanced relabelings) is at most this value.",
)
parser.add_argument(
    "--min-runs",
    type=int,
    default=None,
    help="Never do fewer than this many measured runs of a query per server "
    "(default 5). When given explicitly, the legacy --runs is ignored.",
)
parser.add_argument(
    "--cap",
    type=int,
    default=7,
    help="Maximum number of measured runs of a query per server "
    "(fast queries get a higher cap, see --cap-fast).",
)
parser.add_argument(
    "--cap-fast",
    type=int,
    default=30,
    help="Maximum number of measured runs per server for fast queries "
    "(see --fast-query-seconds): their extra runs are cheap and they need "
    "more runs to reach the precision target.",
)
parser.add_argument(
    "--fast-query-seconds",
    type=float,
    default=0.02,
    help="A query whose median run time is below this on all servers after "
    "--cap runs is considered fast and is allowed up to --cap-fast runs.",
)
parser.add_argument(
    "--max-queries",
    type=int,
    default=None,
    help="Test no more than this number of queries, chosen at random.",
)
parser.add_argument(
    "--soft-max-queries",
    action="store_true",
    help='Let tests marked <test run_all_queries="1"> ignore --max-queries.',
)
parser.add_argument(
    "--queries-to-run",
    nargs="*",
    type=int,
    default=None,
    help="Space-separated list of indexes of queries to test.",
)
parser.add_argument(
    "--max-query-seconds",
    type=int,
    default=15,
    help="For how many seconds at most a query is allowed to run. The script finishes with error if this time is exceeded "
    "on a tested server; an SQL query that only reads and exceeds it on the reference server only is measured on the tested servers.",
)
parser.add_argument(
    "--prewarm-max-query-seconds",
    type=int,
    default=180,
    help="For how many seconds at most a prewarm (cold storage) query is allowed to run. The script finishes with error if this time is exceeded "
    "on a tested server; an SQL query that only reads and exceeds it on the reference server only is measured on the tested servers.",
)
parser.add_argument(
    "--profile-seconds",
    type=int,
    default=0,
    help="For how many seconds to profile a query for which the performance has changed.",
)
parser.add_argument(
    "--code-placement-runs",
    type=int,
    default=0,
    help="After the measured runs of an SQL query, run it this many more times on each server with each of "
    "six hardware counters alone, and as many times with the CPU profiler only. The reruns that "
    "confirm a change ask for it: ci/jobs/scripts/perf/code_placement.py reads these runs to tell "
    "whether the two servers do the same work with the same machine code.",
)
parser.add_argument(
    "--code-placement-seconds",
    type=int,
    default=10,
    help="No new round of --code-placement-runs of a query starts after this many seconds.",
)
parser.add_argument(
    "--profile-all-queries",
    action="store_true",
    help="Profile every query of every test, not only the ones whose performance has "
    "changed. Costs --profile-seconds per query per server. A single test can ask for "
    'the same with <test profile_all_queries="1">.',
)
parser.add_argument(
    "--long", action="store_true", help="Do not skip the tests tagged as long."
)
parser.add_argument(
    "--print-queries", action="store_true", help="Print test queries and exit."
)
parser.add_argument(
    "--print-settings", action="store_true", help="Print test settings and exit."
)
parser.add_argument(
    "--keep-created-tables",
    action="store_true",
    help="Don't drop the created tables after the test.",
)
parser.add_argument(
    "--use-existing-tables",
    action="store_true",
    help="Don't create or drop the tables, use the existing ones instead.",
)
parser.add_argument(
    "--stop-merges",
    action="store_true",
    help="Stop background merges on all servers after the setup queries of a "
    "read-only test and start them again after it. Every test also starts "
    "merges first, because the servers are shared by the tests of a run. "
    "Needs the SYSTEM MERGES privilege.",
)
parser.add_argument(
    "--jemalloc-purge",
    choices=["disabled", "after-fill", "before-each-query", "before-each-run"],
    default="before-each-run",
    help="When to issue SYSTEM JEMALLOC PURGE on all server connections. "
    "Purging equalises per-process jemalloc dirty-page state between LEFT and "
    "RIGHT, which otherwise diverges across the test and causes background "
    "purges to do asymmetric work during measured queries.",
)
parser.add_argument(
    "--table-engine",
    choices=["iceberg_local", "iceberg_s3"],
    default=None,
    help="Create the plain MergeTree tables of the test as Iceberg tables of this "
    "kind instead (see iceberg_engine.py). The rewrite formats each CREATE TABLE "
    "with `clickhouse format` of the last --binary. The setup statements run in "
    "one thread, so that every server gets the same data files.",
)
parser.add_argument(
    "--result-digest",
    action="store_true",
    help="Digest the result of every SQL query on its prewarm run and report the "
    "queries whose results differ between the servers. Costs one more run of every "
    "`FORMAT Null` query per server, so CI does not enable it.",
)
parser.add_argument(
    "--pr-number",
    type=int,
    default=0,
    help="Number of the pull request under test. A setup query marked "
    'do_not_check_in_pr="<this number>" is allowed to fail on the reference '
    "server. With the default 0 no failure is tolerated.",
)
args = parser.parse_args()

if args.coverage_cleanup_only and not args.coverage_output:
    parser.error("--coverage-cleanup-only requires --coverage-output")
if args.coverage_output:
    if max(len(args.host), len(args.port)) != 1:
        parser.error("Coverage collection requires exactly one dedicated server")
    if args.coverage_warm_runs < 1:
        parser.error("--coverage-warm-runs must be positive")
    if args.max_queries or args.queries_to_run or args.keep_created_tables or args.use_existing_tables:
        parser.error("Coverage collection requires all queries and their setup/teardown")

if args.table_engine:
    # Imported only here: a `release_base` run replaces this directory with the
    # reference vintage of the tests, which can predate the module. The directory
    # of the script is not on `sys.path` when Python runs in safe-path mode.
    sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
    import iceberg_engine

if args.min_runs is not None:
    # An explicit --min-runs means the caller speaks the adaptive-policy
    # language: the legacy --runs is ignored to keep the precedence obvious.
    args.runs = None
else:
    args.min_runs = 5
if args.runs is not None:
    # Backward compatibility: --runs (CHPC_RUNS) keeps its historical meaning
    # of "at least this many measured runs" (on master it was the hard
    # minimum before the cumulative-time stop). It only ever widens the
    # policy (never lowers the default minimum), and the tau precision stop
    # does not end a query before the resulting minimum. CI does not pass it
    # (the adaptive defaults apply); manual and release-to-release
    # investigations use e.g. CHPC_RUNS=13 to force a tighter comparison.
    args.min_runs = max(args.min_runs, args.runs)
# A minimum above a cap is contradictory; the minimum wins and the caps grow
# to fit, whichever way it was requested.
args.cap = max(args.cap, args.min_runs)
args.cap_fast = max(args.cap_fast, args.cap)

reportStageEnd("start")

test_name = os.path.splitext(os.path.basename(args.file[0].name))[0]

# The runs of --code-placement-runs, as (name in the query id, settings). Each kind is separate: a counter must
# not count the profiler, and the samples must be of a run that nothing else slows down. Each counter has a run of
# its own: a machine can have fewer free counters than six, and then each counter of a run is counted a part of the
# time and scaled, which is too noisy to compare.
# Keep the names in sync with `COUNTERS` in ci/jobs/scripts/perf/code_placement.py.
CODE_PLACEMENT_COUNTERS = [
    "PerfInstructions",
    "PerfCPUCycles",
    "PerfBranchInstructions",
    "PerfBranchMisses",
    "PerfStalledCyclesFrontend",
    "PerfStalledCyclesBackend",
]
CODE_PLACEMENT_RUN_KINDS = [
    (counter, {"metrics_perf_events_enabled": 1, "metrics_perf_events_list": counter})
    for counter in CODE_PLACEMENT_COUNTERS
] + [
    ("cpu", {"query_profiler_cpu_time_period_ns": 500000, "query_profiler_real_time_period_ns": 0}),
]
# A short query is repeated under the same query id until a run with the CPU profiler took this long on the
# server that runs it first, to have enough samples of it. The other server repeats it as many times: the
# numbers of samples of the two servers are compared.
CODE_PLACEMENT_MIN_PROFILE_SECONDS = 0.2
CODE_PLACEMENT_MAX_REPETITIONS = 50
# The reruns of a test use the same query ids, so the ids of these runs get a part that tells one
# invocation of this script from another.
code_placement_token = format(time.time_ns() // 1000000, "x")
xml_dir = os.path.dirname(os.path.abspath(args.file[0].name))

tree = et.parse(args.file[0])
root = tree.getroot()


def expand_includes(parent, source_dir, stack):
    """Inline <fragment> children in order, with paths relative to their source file."""
    index = 0
    while index < len(parent):
        element = parent[index]
        if element.tag != "include":
            if element.tag in ("query", "settings") and element.get("file"):
                path = os.path.join(source_dir, element.get("file"))
                element.set("file", os.path.relpath(path, xml_dir))
            expand_includes(element, source_dir, stack)
            index += 1
            continue

        filename = element.get("file")
        if not filename or len(element.attrib) != 1:
            raise ValueError('<include> requires exactly one attribute: file="..."')
        path = os.path.realpath(os.path.join(source_dir, filename))
        if path in stack:
            raise ValueError(f"Cyclic performance-test include: {' -> '.join((*stack, path))}")
        fragment = et.parse(path).getroot()
        if fragment.tag != "fragment":
            raise ValueError(f"Performance-test include {path} must have a <fragment> root")
        expand_includes(fragment, os.path.dirname(path), (*stack, path))
        parent.remove(element)
        children = list(fragment)
        parent[index:index] = children
        index += len(children)


expand_includes(root, xml_dir, (os.path.realpath(args.file[0].name),))

reportStageEnd("parse")

# Process query parameters
subst_elems = root.findall("substitutions/substitution")
available_parameters = {}  # { 'table': ['hits_10m', 'hits_100m'], ... }
for e in subst_elems:
    name = e.find("name").text
    values = [v.text for v in e.findall("values/value")]
    if not values:
        raise Exception(f"No values given for substitution {{{name}}}")

    available_parameters[name] = values


# Takes parallel lists of templates, substitutes them with all combos of
# parameters. The set of parameters is determined based on the first list.
# Note: keep the order of queries -- sometimes we have DROP IF EXISTS
# followed by CREATE in create queries section, so the order matters.
def substitute_parameters(query_templates, other_templates=[]):
    query_results = []
    other_results = [[]] * (len(other_templates))
    for i, q in enumerate(query_templates):
        try:
            # We need stable order of keys here, so that the order of substitutions
            # is always the same, and the query indexes are consistent across test
            # runs.
            keys = sorted(set(n for _, n, _, _ in string.Formatter().parse(q) if n))
            values = [available_parameters[k] for k in keys]
            combos = itertools.product(*values)
            for c in combos:
                with_keys = dict(zip(keys, c))
                query_results.append(q.format(**with_keys))
                for j, t in enumerate(other_templates):
                    other_results[j].append(t[i].format(**with_keys))
        except (KeyError, ValueError, IndexError) as e:
            raise Exception(
                f"Failed to substitute parameters ({type(e).__name__}: {e}) "
                f"in the template:\n{q}\n"
                f"Parameters available from <substitutions>: "
                f"{sorted(available_parameters)}. Every {{name}} in a "
                "performance test is expanded as a substitution placeholder; "
                "if the braces are literal SQL syntax (e.g. a parameterized "
                "view parameter like {ts:DateTime64(3)}), escape them by "
                "doubling: {{...}}."
            ) from e
    if len(other_templates):
        return query_results, other_results
    else:
        return query_results


def split_sql_statements(sql):
    """Split SQL into statements on semicolons, respecting quoted literals/identifiers, -- and # comments, and /* block comments */."""
    statements = []
    current = []
    quote_char = ""
    in_line_comment = False
    in_block_comment = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        next_ch = sql[i + 1] if i + 1 < len(sql) else ""
        if in_line_comment:
            current.append(ch)
            if ch == "\n":
                in_line_comment = False
        elif in_block_comment:
            current.append(ch)
            if ch == "*" and next_ch == "/":
                current.append("/")
                i += 1
                in_block_comment = False
        elif quote_char:
            current.append(ch)
            if ch == quote_char and next_ch == quote_char:
                current.append(quote_char)
                i += 1
            elif ch == quote_char:
                quote_char = ""
        elif (ch == "-" and next_ch == "-") or (ch == "#"):
            in_line_comment = True
            current.append(ch)
        elif ch == "/" and next_ch == "*":
            in_block_comment = True
            current.append(ch)
        elif ch in ("'", '"', "`"):
            quote_char = ch
            current.append(ch)
        elif ch == ";":
            stmt = "".join(current).strip()
            if stmt:
                statements.append(stmt)
            current = []
        else:
            current.append(ch)
        i += 1
    stmt = "".join(current).strip()
    if stmt:
        statements.append(stmt)
    return statements


def first_keyword(sql):
    """Return the first SQL keyword from a statement, skipping --, #, and /* */ comments."""
    i = 0
    while i < len(sql):
        ch = sql[i]
        next_ch = sql[i + 1] if i + 1 < len(sql) else ""
        if ch in (" ", "\t", "\n", "\r"):
            i += 1
        elif (ch == "-" and next_ch == "-") or ch == "#":
            nl = sql.find("\n", i)
            i = nl + 1 if nl != -1 else len(sql)
        elif ch == "/" and next_ch == "*":
            end = sql.find("*/", i + 2)
            i = end + 2 if end != -1 else len(sql)
        else:
            # Found start of a token → read until whitespace or special chars
            j = i
            while j < len(sql) and sql[j] not in (" ", "\t", "\n", "\r", "(", ";"):
                j += 1
            return sql[i:j].upper()
    return ""


def execute_query_group(connection, q_list, query_id, settings, results=None):
    """
    Execute a group of SQL statements sequentially and return the total server-side elapsed time.
    Some benchmark queries (e.g. TPC-DS Q14) consist of multiple SELECT statements in one file.
    We run them together and sum the elapsed time so that they appear as a single entry in the performance report.
    The rows of each statement are appended to `results` when it is given.
    """
    total = 0
    for q in q_list:
        try:
            rows = connection.execute(q, query_id=query_id, settings=settings)
            if results is not None:
                # A result too large to digest is not kept: it would stay in memory during the measured runs.
                results.append(rows if not isinstance(rows, list) or len(rows) <= RESULT_DIGEST_MAX_ROWS else None)
            del rows
        except Exception as e:
            # For the censored time of a query that timed out.
            e.elapsed_before = total
            raise
        total += connection.last_query.elapsed
    return total


# The result of a query is compared between the servers by a digest of the rows
# of its prewarm run: no extra query, and nothing added to the measured runs. A
# larger result is not digested: the rows are hashed on the client.
RESULT_DIGEST_MAX_ROWS = 200_000

# Data generated by such a function differs between the servers.
NONDETERMINISTIC_DATA = re.compile(
    r"\b(rand\w*|random\w*|generate(UUID|ULID|Snowflake)\w*|fuzzBits|now\w*|today|yesterday"
    r"|serverUUID|hostName)\s*\("
    # The `GenerateRandom` engine picks a new seed unless its first argument is one.
    r"|\bENGINE\s*=?\s*GenerateRandom\b(?!\s*\(\s*\d)",
    re.IGNORECASE,
)
GENERATE_RANDOM_CALL = re.compile(r"\bgenerateRandom\s*\(", re.IGNORECASE)
# `generateRandom('<structure>', <seed>`: a string literal with its escapes, then a literal number.
SEEDED_GENERATE_RANDOM = re.compile(r"\s*'(?:[^'\\]|\\.|'')*'\s*,\s*-?\d+\b")


def has_unseeded_generate_random(text):
    """Whether `text` calls `generateRandom` without a seed, which picks a new
    one on every call. Conservative: a seed that is not a literal number after
    the structure literal counts as no seed."""
    return any(
        not SEEDED_GENERATE_RANDOM.match(text, m.end())
        for m in GENERATE_RANDOM_CALL.finditer(text)
        # The `GenerateRandom` engine, whose seed is the first argument, is in `NONDETERMINISTIC_DATA`.
        if not re.search(r"\bENGINE\s*=?\s*$", text[: m.start()], re.IGNORECASE)
    )


def nondeterministic_data(text):
    return bool(NONDETERMINISTIC_DATA.search(text)) or has_unseeded_generate_random(text)
# The result of such a query can differ between two runs of the same server
# (with `has_unseeded_generate_random`).
NONDETERMINISTIC_QUERY = re.compile(
    NONDETERMINISTIC_DATA.pattern
    + r"|\b(uptime|queryID|initialQueryID|blockNumber|rowNumberIn\w+|runningDifference\w*"
    r"|runningAccumulate|neighbor|any|anyLast|anyHeavy|groupArray\w*|groupUniqArray\w*|topK\w*"
    r"|first_value|last_value|sleep\w*|_part\w*|_block_number|_row_number|_path|_file"
    # Sampling and approximate aggregate functions, with their combinators.
    r"|quantile\w*|median\w*|groupArraySample\w*|reservoirSample\w*|stochastic\w*|approx\w*)\s*\("
    r"|\bsystem\.\w+|\bLIMIT\b",
    re.IGNORECASE,
)


def _normalize_value(value):
    """A value that compares equal across the representations of the same
    result: floats rounded to 6 significant digits (parallel aggregation
    changes the last bits), `Bool` as an integer and an integral `Decimal` as
    an integer (the Iceberg configuration widens such columns)."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, float):
        return "nan" if math.isnan(value) else format(value, ".6g")
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else str(value.normalize())
    if isinstance(value, (list, tuple)):
        return tuple(map(_normalize_value, value))
    if isinstance(value, dict):
        # Sorted by the representation: normalized keys can be of different types (an integral and a fractional `Decimal`).
        return tuple(sorted(((_normalize_value(k), _normalize_value(v)) for k, v in value.items()), key=repr))
    return value


class ServerDigest:
    """The (rows, hash) that the server computed for a statement, see `digest_statement`."""

    def __init__(self, rows, digest):
        self.rows = rows
        self.digest = digest


def result_digest(statement_results):
    """(rows, digest) of the results of the statements of a query, or None when
    a result is too large. The digest does not depend on the order of rows."""
    rows = 0
    digest = 0
    for i, result in enumerate(statement_results):
        if result is None:
            return None
        if isinstance(result, ServerDigest):
            rows += result.rows
            h = hashlib.blake2b(repr((i, result.digest)).encode(), digest_size=8)
            digest = (digest + int.from_bytes(h.digest(), "little")) % 2**64
            continue
        if not isinstance(result, list):
            continue
        rows += len(result)
        for row in result:
            h = hashlib.blake2b(repr((i, _normalize_value(row))).encode(), digest_size=8)
            digest = (digest + int.from_bytes(h.digest(), "little")) % 2**64
    return rows, f"{digest:016x}"


FORMAT_NULL = re.compile(r"\bFORMAT\s+Null\b", re.IGNORECASE)


FLOAT_TYPE = re.compile(r"^(Nullable\()?(Float32|Float64|BFloat16)\)?$")


def digest_statement(connection, statement, settings):
    """For a `SELECT ... FORMAT Null`, whose rows the server does not send, a
    statement that digests the rows on the server instead; else None. A float
    column is rounded to 6 significant digits first, as `_normalize_value` does
    on the client; floats nested in other types are not."""
    if first_keyword(statement) not in ("SELECT", "WITH") or not FORMAT_NULL.search(statement):
        return None
    query = FORMAT_NULL.sub("", statement).strip().rstrip(";")
    columns = connection.execute(f"DESCRIBE ({query})", settings=settings)
    values = []
    for name, column_type, *_ in columns:
        column = "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"
        if FLOAT_TYPE.match(column_type):
            # Both branches of `if` are evaluated for a constant: `log10` gets 1 for zero, NaN and infinity.
            regular = f"isFinite({column}) AND {column} != 0"
            column = f"if({regular}, round({column}, 5 - toInt32(floor(log10(if({regular}, abs({column}), 1))))), {column})"
        values.append(column)
    return f"SELECT count(), sum(cityHash64(toString(tuple({', '.join(values)})))) FROM ({query})"


def query_digest(connection, q_item, query_id, settings, statement_results=None):
    """(rows, digest) of the result of a query on one server, or None when it is
    too large. The rows of a statement whose result the server sends are taken
    from `statement_results` when given, else the statement is run again."""
    results = []
    for i, statement in enumerate(q_item["statements"]):
        digest_query = digest_statement(connection, statement, settings)
        if digest_query is not None:
            ((count, server_hash),) = connection.execute(digest_query, query_id=f"{query_id}.digest{i}", settings=settings)
            results.append(ServerDigest(count, server_hash))
        elif statement_results is not None:
            results.append(statement_results[i])
        else:
            execute_query_group(connection, [statement], f"{query_id}.digest{i}", settings, results)
    return result_digest(results)


def is_timeout(e):
    """Whether `e` is a query, or a shell script, that ran out of its time limit."""
    return isinstance(e, subprocess.TimeoutExpired) or getattr(e, "code", None) == TIMEOUT_EXCEEDED


def censored_elapsed(e, budget):
    """With `--long`, a timeout's censored time (the completed statements plus `budget`), else `None`."""
    if args.long and is_timeout(e):
        return getattr(e, "elapsed_before", 0) + budget


# The first keywords of the statements that only read.
READ_KEYWORDS = {"SELECT", "WITH", "EXPLAIN", "SHOW", "DESCRIBE", "DESC", "EXISTS"}


def is_read_only(q_item):
    """Whether a query is SQL statements that only read: such a query leaves a server as it was when
    it is cut by its time limit. A statement that starts with `WITH` can be an `INSERT`, so it
    counts as reading only when it has no such word."""

    def reads(statement):
        keyword = first_keyword(statement)
        if keyword == "WITH":
            return not re.search(r"\bINSERT\b", statement, re.IGNORECASE)
        return keyword in READ_KEYWORDS

    return q_item["kind"] == "sql" and all(reads(s) for s in q_item["statements"])


def load_settings_file(xml_root, base_dir):
    """Load and merge settings from every <settings file="..."/> element.

    After include expansion a test can carry more than one file-backed <settings>
    (e.g. one from the test and one from an included fragment); honor them all
    instead of silently dropping every file but the first. Inline settings are
    already merged across all <settings> blocks via findall("settings/*")."""
    merged = {}
    for elem in xml_root.findall("settings"):
        if "file" not in elem.attrib:
            continue
        path = os.path.join(base_dir, elem.attrib["file"])
        with open(path, "r", encoding="utf-8") as f:
            merged.update(json.load(f)["settings"])
    return merged


# Build a list of test queries, substituting parameters to query templates.
# Queries can be specified inline or loaded from external files via the "file" attribute.
# Multi-statement files (e.g. TPC-H Q15: CREATE VIEW; SELECT; DROP VIEW) are split:
# CREATE/DROP become global setup/teardown queries, and only the SELECT becomes the timed test query. 
# This is a simplification: the setup/teardown is shared across all queries, not per-query.
# This works, but will break if two query files create views with the same name. 
# Not worth fixing properly unless we have such scenario, the whole perf test suite needs a rewrite.
extra_create_queries = []
extra_drop_queries = []
# Each entry is a "query item" dict describing one timed unit of work:
#   {"kind": "sql",   "statements": [...]}  -- run over the native protocol,
#   {"kind": "shell", "script": "..."}      -- run as a bash script, see below.
test_queries = []
for e in root.findall("query"):
    # A disabled query keeps its query_index, the key of the performance history, but is not run.
    disabled = e.get("disabled", "0") not in ("0", "false", "")
    if e.get("type") == "shell":
        # A shell-script query: a snippet of bash executed for each server and
        # measured by its wall-clock time. This lets us benchmark things the
        # native protocol cannot express -- HTTP end-to-end latency, response
        # compression, tool startup time, etc. The script talks to the server
        # using the $CLICKHOUSE_* environment variables (binary, host, ports,
        # client, local, curl, url) prepared per-server, mirroring the stateless
        # tests in tests/queries/shell_config.sh.
        #
        # Parameter substitution is intentionally NOT applied to shell scripts,
        # because they routinely use '${var}' and '{a,b}' brace expansion that
        # would collide with the '{name}' substitution syntax. Settings from the
        # <settings> element are not applied either -- pass them via the URL or
        # client arguments inside the script.
        if not e.text or not e.text.strip():
            raise Exception('Empty <query type="shell"> in the test file')
        test_queries.append({"kind": "shell", "script": e.text, "disabled": disabled})
        continue

    if "file" in e.attrib:
        query_path = os.path.join(xml_dir, e.attrib["file"])
        with open(query_path, "r", encoding="utf-8") as f:
            full_text = f.read().strip()
        statements = split_sql_statements(full_text)
        select_stmts = []
        for stmt in statements:
            keyword = first_keyword(stmt)
            if keyword in ("CREATE", "ALTER"):
                if not disabled:
                    extra_create_queries.append(stmt)
            elif keyword in ("DROP", "TRUNCATE"):
                if not disabled:
                    extra_drop_queries.append(stmt)
            else:
                select_stmts.append(stmt)
        # Some benchmark queries (e.g. TPC-DS Q14) have multiple SELECTs in one file.
        # They are executed together and timed as a single entry in the report.
        # Substitution parameters are expanded per-statement and then zipped, so that each group contains statements with same parameters.
        # Example:
        #   select_stmts = ["SELECT FROM {t}.x", "SELECT FROM {t}.y"], {t} = [a, b]
        #   expanded = [["SELECT FROM a.x", "SELECT FROM b.x"], ["SELECT FROM a.y", "SELECT FROM b.y"]]
        #   zip(*expanded) -> ("SELECT FROM a.x", "SELECT FROM a.y"), ("SELECT FROM b.x", "SELECT FROM b.y")
        expanded = [substitute_parameters([s]) for s in select_stmts]
        for group in zip(*expanded):
            test_queries.append({"kind": "sql", "statements": list(group), "disabled": disabled})
    else:
        test_queries += [
            {"kind": "sql", "statements": [s], "disabled": disabled} for s in substitute_parameters([e.text])
        ]


def query_display(item):
    """Human-readable representation of a query item for the report."""
    if item["kind"] == "shell":
        return item["script"]
    return ";\n".join(item["statements"])


# If we're given a list of queries to run, check that it makes sense.
for i in args.queries_to_run or []:
    if i < 0 or i >= len(test_queries):
        print(
            f"There is no query no. {i} in this test, only [{0}-{len(test_queries) - 1}] are present"
        )
        exit(1)

# If we're only asked to print the queries, do that and exit.
if args.print_queries:
    for i in args.queries_to_run or range(0, len(test_queries)):
        print(query_display(test_queries[i]))
    exit(0)

# If we're only asked to print the settings, do that and exit. These are settings
# for clickhouse-benchmark, so we print them as command line arguments, e.g.
# '--max_memory_usage=10000000'.
if args.print_settings:
    # Settings from JSON file: <settings file="path/to/settings.json"/>
    for key, value in load_settings_file(root, xml_dir).items():
        print(f"--{key}={value}")
    # Inline settings: <settings><key>value</key></settings> (can override file settings)
    for s in root.findall("settings/*"):
        print(f"--{s.tag}={s.text}")

    exit(0)

for i in args.queries_to_run or []:
    if test_queries[i]["disabled"]:
        print(f"The query no. {i} is disabled in this test")
        exit(1)

# Skip long tests
if not args.long:
    for tag in root.findall(".//tag"):
        if tag.text == "long":
            print("skipped\tTest is tagged as long.")
            sys.exit(0)

# Termination must reach the teardown, and prewarm re-raises this class.
signal.signal(signal.SIGTERM, signal.default_int_handler)

if args.table_engine and root.get("iceberg", "1") in ("0", "false"):
    print(f"skipped\tTest opts out of --table-engine {args.table_engine}.")
    sys.exit(0)

# The configuration measures the tables the test creates: a test without a
# `create_query` would only repeat its MergeTree run.
if args.table_engine and not root.findall("create_query"):
    print(f"skipped\tTest has no create_query to run with --table-engine {args.table_engine}.")
    sys.exit(0)

# Shell-script queries do not yet carry the connection options that the SQL path
# honours. SQL queries connect through `clickhouse_driver.Client` with `--user` /
# `--password` / `--secure`, but the per-server shell environment built by
# `shell_env_for` always uses an unauthenticated, plaintext `$CLICKHOUSE_CLIENT`
# and a `http://` `$CLICKHOUSE_URL`. Running shell queries under non-default
# credentials or TLS would therefore either fail outright or, worse, measure a
# different (default plaintext) endpoint than the SQL setup/prewarm connected to,
# silently invalidating the comparison. Until the shell helpers carry these
# options, fail closed: reject the test up front rather than benchmark the wrong
# endpoint. (Done after the `--print-queries` / `--print-settings` early exits so
# those read-only paths are unaffected.)
has_shell_queries = any(q["kind"] == "shell" and not q["disabled"] for q in test_queries)
if has_shell_queries and (args.user != "default" or args.password != "" or args.secure):
    raise Exception(
        'Shell-script queries (<query type="shell">) do not support the '
        "--user / --password / --secure connection options yet: the shell "
        "environment always connects without authentication over plaintext HTTP. "
        "Remove these options, or run this test without shell-script queries."
    )

# Setup queries, in document order. The do_not_check_in_pr attribute is honoured only on these elements.
setup_query_elements = [e for e in root.findall("./*") if e.tag in ("create_query", "fill_query")]

for e in root.iter():
    if "do_not_check_in_pr" in e.attrib and e not in setup_query_elements:
        raise Exception(
            "do_not_check_in_pr is only allowed on top-level <create_query> "
            f"and <fill_query> elements, but was found on <{e.tag}>"
        )

if has_shell_queries and any("do_not_check_in_pr" in e.attrib for e in setup_query_elements):
    raise Exception(
        "do_not_check_in_pr is not compatible with shell queries: a shell "
        "performance test must run on every server to be comparable"
    )

# Failpoints are test-wide: enable before setup and disable after teardown.
# Unlike do_not_check_in_pr, a build without failpoint support makes the
# comparison inapplicable; an unknown name on the reference side does too,
# but only if the new server accepted it. Other enable errors are fatal.
failpoint_enables = []
failpoint_disables = []
declared_failpoints = set()
disabled_failpoints = set()
for e in root.findall("failpoint"):
    name = (e.text or "").strip()
    action = e.get("action")
    if (
        len(e.attrib) != 1
        or action not in ("enable", "disable")
        or len(e) != 0
        or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name)
    ):
        raise ValueError(
            '<failpoint> requires action="enable" or "disable" and a failpoint name'
        )
    if action == "enable":
        if name in declared_failpoints:
            raise ValueError(f"Failpoint {name} is enabled more than once")
        declared_failpoints.add(name)
        failpoint_enables.append(name)
    else:
        if name not in declared_failpoints or name in disabled_failpoints:
            raise ValueError(f"Failpoint {name} is disabled without a matching enable")
        disabled_failpoints.add(name)
        failpoint_disables.append(name)

# Setup queries paired with a flag. Tolerate query's failure on the reference server
# only when do_not_check_in_pr matches --pr-number.
create_query_templates = []
for e in setup_query_elements:
    attr = e.get("do_not_check_in_pr")
    if attr is not None and not re.fullmatch("[1-9][0-9]*", attr):
        raise Exception(
            f'Invalid do_not_check_in_pr="{attr}" on <{e.tag}> in the test '
            "file: must be the number of the pull request that introduces "
            "the test (a positive integer)"
        )
    create_query_templates.append(
        (e.text, attr is not None and int(attr) == args.pr_number)
    )

# <query file=...> have no element to carry the attribute. We can add support for it later if needed.
create_query_templates += [(template, False) for template in extra_create_queries]

# Print report threshold for the test if it is set.
ignored_relative_change = 0.05
if "max_ignored_relative_change" in root.attrib:
    ignored_relative_change = float(root.attrib["max_ignored_relative_change"])
    print(f"report-threshold\t{ignored_relative_change}")

# Opt-in per run or per test: profile every query, not only those whose timings changed.
profile_all_queries = args.profile_all_queries or root.attrib.get(
    "profile_all_queries", "0"
) not in ("0", "false", "")

# Opt-in per test: run every query. Honored only with --soft-max-queries.
run_all_queries = root.attrib.get("run_all_queries", "0") not in ("0", "false", "")

# Per test: the time budget of each statement, in prewarm and in measured runs.
if "max_query_seconds" in root.attrib:
    args.max_query_seconds = int(root.attrib["max_query_seconds"])
    args.prewarm_max_query_seconds = args.max_query_seconds

# With --stop-merges, background merges are stopped on every server after the
# setup queries, so the measured queries of both servers see the part layout the
# setup left, and no merge competes with them for the CPU. A test whose measured
# queries write or run shell scripts needs merges, so they keep running for it;
# `keep_merges_running="1"` on <test> opts out explicitly.
WRITE_KEYWORDS = {
    "INSERT", "ALTER", "OPTIMIZE", "SYSTEM", "DELETE", "UPDATE", "TRUNCATE",
    "CREATE", "DROP", "RENAME", "EXCHANGE", "ATTACH", "DETACH", "KILL",
    "BACKUP", "RESTORE",
}


def statement_writes(s):
    keyword = first_keyword(s)
    # `WITH ... INSERT` and `... PARALLEL WITH <statement>` hide a write behind the first keyword.
    return (
        keyword in WRITE_KEYWORDS
        or (keyword == "WITH" and re.search(r"\bINSERT\b", s, re.IGNORECASE) is not None)
        or re.search(r"\bPARALLEL\s+WITH\b", s, re.IGNORECASE) is not None
    )


def query_writes(q):
    """Whether running a measured query can change what its next run reads."""
    return q["kind"] != "sql" or any(statement_writes(s) for s in q["statements"])


stop_merges = (
    args.stop_merges
    and root.attrib.get("keep_merges_running", "0") in ("0", "false", "")
    and not any(query_writes(q) for q in test_queries if not q["disabled"])
)

reportStageEnd("before-connect")

# Open connections
servers = [
    { "host": host or args.host[0], "port": port or args.port[0], "user": args.user, "password": args.password, "secure": args.secure }
    for (host, port) in itertools.zip_longest(args.host, args.port)
]
# Setup statements like `OPTIMIZE ... FINAL` are silent for long; raise the 300 s default under `--long`.
driver_options = {"send_receive_timeout": 30 * 60} if args.long else {}
if args.coverage_output:
    if has_shell_queries:
        # Scripts can start other processes whose coverage is not collected.
        print("skipped\tShell queries require subprocess coverage collection")
        sys.exit(0)
    # Instrumented setup and queries share the wrapper's remaining shard budget.
    # A release-query or socket timeout must not cut a coverage test short.
    driver_options.update(send_receive_timeout=None, settings={"max_execution_time": 0})
# Force settings_is_important to fail queries on unknown settings.
all_connections = [
    clickhouse_driver.Client(**server, settings_is_important=True, **driver_options) for server in servers
]
# Connection 0 is the reference only in a comparison: a single server is the tested one.
reference = 0 if len(all_connections) > 1 else None

coverage = None
if args.coverage_output and not args.coverage_cleanup_only:
    sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
    from perf_coverage import CoverageCollector

    # A separate control connection keeps XML query settings (e.g. readonly,
    # output formats, time limits) away from the collector and its exports.
    coverage = CoverageCollector(
        clickhouse_driver.Client(
            **servers[0], send_receive_timeout=None,
            settings={"max_execution_time": 0, "max_result_rows": 0, "max_result_bytes": 0},
        ),
        args.coverage_output, test_name, test_queries, args.coverage_warm_runs,
    )
    coverage.start("setup")

drop_query_templates = [q.text for q in root.findall("drop_query")] + extra_drop_queries
# The connections that run the setup queries, and so the drop queries.
setup_connections = []
threads = []
teardown_done = False
teardown_clean_result = False
# Record an enable attempt BEFORE issuing it: a connection may lose its response
# after the server applied the command. The exit hook handles failed setup,
# failed queries, and tests without an explicit disable. Normal teardown also
# calls this directly so cleanup errors are visible as test failures.
enabled_failpoints = {}


def report_clean():
    """`CHServer.run_test` reuses the servers only after this marker."""
    if teardown_clean_result and not enabled_failpoints:
        print("teardown-complete")


def teardown():
    """Return True only if every drop query succeeded or found its object absent."""
    global teardown_done, teardown_clean_result
    if teardown_done:
        return
    teardown_done = True
    if any(t.is_alive() for t in threads):
        print("teardown-skipped\tsetup workers active")
        return False
    if coverage:
        coverage.start("teardown")
    # A drop query that waits for a mutation would hang while merges are stopped.
    if stop_merges:
        for c in (all_connections[i] for i in setup_connections):
            c.execute("SYSTEM START MERGES")
    clean = True
    for conn_index in setup_connections:
        c = all_connections[conn_index]
        for q in substitute_parameters(drop_query_templates):
            try:
                c.execute(q)
                print(f"drop\t{conn_index}\t{c.last_query.elapsed}\t{tsv_escape(q)}")
            except Exception as e:
                # The object is not there, so the server is clean.
                if getattr(e, "code", None) in (UNKNOWN_TABLE, UNKNOWN_DATABASE):
                    continue
                print(f"drop query failed on server {conn_index}: {q}\n{e}", file=sys.stderr)
                clean = False
    teardown_clean_result = clean
    if coverage:
        coverage.stop()
    return clean


# Registered first so it runs last, after `teardown` and `disable_failpoints_on_exit`.
atexit.register(report_clean)
# Runs after an uncaught exception, `KeyboardInterrupt` and `sys.exit` too.
if not args.keep_created_tables and not args.use_existing_tables:
    atexit.register(teardown)

def disable_enabled_failpoints(names=None):
    first_error = None
    for name in (names if names is not None else list(enabled_failpoints)):
        indexes = enabled_failpoints.get(name)
        if indexes is None:
            continue
        for index in list(indexes):
            try:
                all_connections[index].execute(f"SYSTEM DISABLE FAILPOINT {name}")
                indexes.remove(index)
            except Exception as e:
                if first_error is None:
                    first_error = e
        if not indexes:
            del enabled_failpoints[name]
    if first_error is not None:
        raise first_error


def disable_failpoints_on_exit():
    if enabled_failpoints:
        try:
            disable_enabled_failpoints()
        except Exception:
            # A cleanup failure must not hide the original exception.
            logging.exception("Could not disable all performance-test failpoints")


atexit.register(disable_failpoints_on_exit)

# Long-lived workers to fan out per-connection commands (SYSTEM JEMALLOC PURGE
# etc.) in parallel so both servers see the same operation at the same wall
# clock moment.
purge_pool = ThreadPoolExecutor(max_workers=max(1, len(all_connections)))


def nth_or_first(seq, index):
    """Value parallel to server `index`, reusing the first one for a short list
    (e.g. a single --binary shared by every server)."""
    return seq[index] if index < len(seq) else seq[0]


def shell_env_for(conn_index):
    """Build the environment for a shell-script query targeting server
    `conn_index`. The variable names mirror tests/queries/shell_config.sh so that
    perf shell scripts look like ordinary stateless tests. Each server gets its
    own binary, ports and derived commands, so the same script measures the LEFT
    and the RIGHT build independently."""
    server = servers[conn_index]
    host = str(server["host"])
    tcp_port = str(server["port"])
    http_port = str(nth_or_first(args.http_port, conn_index))
    binary = nth_or_first(args.binary, conn_index)
    # Resolve a relative path (e.g. 'left/clickhouse') to an absolute one so the
    # script can be run from any working directory. A bare name like 'clickhouse'
    # is left untouched and resolved via $PATH.
    if "/" in binary:
        binary = os.path.abspath(binary)

    env = dict(os.environ)
    env["CLICKHOUSE_BINARY"] = binary
    env["CLICKHOUSE_HOST"] = host
    env["CLICKHOUSE_PORT_TCP"] = tcp_port
    env["CLICKHOUSE_PORT_HTTP"] = http_port
    env["CLICKHOUSE_DATABASE"] = "default"
    env["CLICKHOUSE_CLIENT"] = f"{binary} client --host {host} --port {tcp_port}"
    # `--tmp` keeps the old behavior of a unique temporary directory per
    # process: without it, `clickhouse-local` uses the persistent default
    # directory in the home, and a benchmark starting several of them at once
    # (e.g. tests/performance/insert_direct_parallel.xml) would fail with
    # `Another server instance in same directory is already running`. The
    # reference build of the comparison can be older than this option: it
    # rejects `--tmp` as an unrecognized argument, but it already uses a unique
    # temporary directory by default, so the option is passed only to a binary
    # that lists it in `--help`.
    local_help = subprocess.run(
        [binary, "local", "--help"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    local_tmp_option = (
        " --tmp" if re.search(r"^\s*--tmp\s", local_help, re.MULTILINE) else ""
    )
    env["CLICKHOUSE_LOCAL"] = f"{binary} local{local_tmp_option}"
    # `--fail` makes curl exit non-zero on an HTTP 4xx/5xx response, and `-S`
    # prints the error even under `-s`. Unlike tests/queries/shell_config.sh
    # (which omits `--fail` because some stateless tests inspect error bodies),
    # a performance benchmark must fail closed: otherwise an HTTP error response
    # would be timed and reported as a fast successful sample, silently
    # invalidating the comparison.
    env["CLICKHOUSE_CURL"] = "curl -q -sS --fail --max-time 120"
    env["CLICKHOUSE_URL"] = f"http://{host}:{http_port}/"
    return env


shell_envs = {}


def run_shell_query(conn_index, script, timeout):
    """Run a shell-script query for one server and return its wall-clock time.

    The script is executed with `bash -e -o pipefail` in its own session
    (`start_new_session=True`), so the whole process tree it spawns shares one
    process group. On timeout the entire group is killed: `subprocess` alone
    would only terminate the immediate `bash`, leaving children such as `curl`
    or `$CLICKHOUSE_LOCAL` running, which could keep consuming CPU/network or
    hold a server-side query open and pollute later measurements. Standard
    output is discarded (the script itself decides what to read and where to
    write it); standard error is captured for diagnostics. A non-zero exit code
    raises an exception, which the caller treats the same way as a failed SQL
    query."""
    env = shell_envs.get(conn_index)
    if env is None:
        env = shell_envs[conn_index] = shell_env_for(conn_index)
    start = time.perf_counter()
    proc = subprocess.Popen(
        ["bash", "-e", "-o", "pipefail", "-c", script],
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        _, stderr_bytes = proc.communicate(timeout=timeout)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        # Kill the whole process group, not just `bash`, then reap it.
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.communicate()
        raise
    elapsed = time.perf_counter() - start
    if proc.returncode != 0:
        stderr = stderr_bytes.decode("utf-8", errors="replace").strip()
        raise Exception(
            f"Shell query failed on server {conn_index} with exit code "
            f"{proc.returncode}:\n{stderr}"
        )
    return elapsed


for i, s in enumerate(servers):
    ssl_status = "SSL" if s["secure"] else "no-SSL"
    print(f'server\t{i}\t{s["host"]}\t{s["port"]}\t{s["user"]}\t{ssl_status}')

reportStageEnd("connect")

if args.coverage_cleanup_only:
    setup_connections = list(range(len(all_connections)))
    sys.exit(0 if teardown() else 1)

# The servers are shared by all tests of the run, so undo a `SYSTEM STOP MERGES`
# left by a previous test that did not reach its teardown.
if args.stop_merges:
    for c in all_connections:
        c.execute("SYSTEM START MERGES")

if not args.use_existing_tables:
    # Run drop queries, ignoring errors. Do this before all other activity,
    # because clickhouse_driver disconnects on error (this is not configurable),
    # and the new connection loses the changes in settings.
    drop_queries = substitute_parameters(drop_query_templates)
    for conn_index, c in enumerate(all_connections):
        for q in drop_queries:
            try:
                c.execute(q)
                print(f"drop\t{conn_index}\t{c.last_query.elapsed}\t{tsv_escape(q)}")
            except:
                pass

    reportStageEnd("drop-1")

# One-line summary per connection whose tolerated setup query failed there.
setup_error_on_connection = [None] * len(all_connections)

# First apply JSON settings (<settings file="..."/>), then inline (<settings><key>value</key></settings>).
# Inline settings override file settings.
file_settings = load_settings_file(root, xml_dir)
inline_settings = root.findall("settings/*")
for s in inline_settings:
    if s.get("allow_missing_on_reference", "0") not in ("0", "1"):
        raise Exception(f"allow_missing_on_reference must be 0 or 1 for setting {s.tag}")
reference_optional_settings = {
    s.tag for s in inline_settings if s.get("allow_missing_on_reference") == "1"
}
if reference_optional_settings and any(q["kind"] == "shell" for q in test_queries):
    raise Exception("allow_missing_on_reference is only supported for SQL benchmarks")
for conn_index, c in enumerate(all_connections):
    # A new opt-in optimization can be compared with an older reference build
    # without making unknown settings optional on the build being tested.
    # A single-server run has no reference: all settings remain required there.
    reference_settings = None
    if conn_index == 0 and len(all_connections) > 1 and reference_optional_settings:
        reference_settings = {row[0] for row in c.execute("SELECT name FROM system.settings")}
    for key, value in file_settings.items():
        c.settings[key] = str(value)
    for s in inline_settings:
        if (
            s.get("allow_missing_on_reference") == "1"
            and reference_settings is not None
            and s.tag not in reference_settings
        ):
            c.settings.pop(s.tag, None)
            print(f"reference-setting-unavailable\t{s.tag}\t{tsv_escape(s.text or '')}")
            continue
        c.settings[s.tag] = s.text
    if args.table_engine:
        c.settings.update(iceberg_engine.SETTINGS)
    if coverage:
        c.settings["max_execution_time"] = 0
    # We have to perform a query to make sure the settings work. Otherwise an
    # unknown setting will lead to failing precondition check, and we will skip
    # the test, which is wrong.
    try:
        c.execute("select 1")
    except Exception:
        # With `--long`, the reference may lack a setting: nothing more runs there.
        if conn_index != reference or not args.long:
            raise
        setup_error_on_connection[conn_index] = "settings failed on the reference server, running the test on the new server only"
        print(f"{setup_error_on_connection[conn_index]}\n{traceback.format_exc()}", file=sys.stderr)
    else:
        for name in sorted(reference_optional_settings):
            if name in c.settings:
                print(f"setting\t{conn_index}\t{name}\t{tsv_escape(c.settings[name])}")

reportStageEnd("settings")

setup_connections = [i for i, e in enumerate(setup_error_on_connection) if not e]
for name in failpoint_enables:
    enable_errors = {}
    for conn_index in setup_connections:
        c = all_connections[conn_index]
        enabled_failpoints.setdefault(name, set()).add(conn_index)
        try:
            c.execute(f"SYSTEM ENABLE FAILPOINT {name}")
        except Exception as error:
            enable_errors[conn_index] = error
    if enable_errors:
        def can_skip(index, error):
            if not isinstance(error, clickhouse_driver.errors.ServerException):
                return False
            if error.code == 344:  # `SUPPORT_IS_DISABLED`
                return any(
                    message in error.message
                    for message in (
                        "The server was compiled without FIU support",
                        "Fail points are disabled because ClickHouse was built without libfiu",
                    )
                )
            return (
                index == 0
                and len(all_connections) == 2
                and 1 not in enable_errors
                and error.code == 36  # `BAD_ARGUMENTS`
                and f"Cannot find fail point {name}" in error.message
            )

        fatal_errors = [
            error for index, error in enable_errors.items()
            if not can_skip(index, error)
        ]
        if fatal_errors:
            raise fatal_errors[0]
        # A server that rejected the name or lacks FIU cannot have it enabled.
        for index in enable_errors:
            enabled_failpoints[name].discard(index)
        disable_enabled_failpoints()
        print(f"skipped\tfailpoint {name} not supported - skip")
        sys.exit(0)

# Diagnostics of setup queries tolerated on the reference server, reported
# from the main thread below. They must not reach this test's stderr: a
# persisted stderr becomes Run Errors rows, which are documented as requiring
# action, and these rows would hide the error that actually failed the run.
tolerated_setup_diagnostics = []

if not args.use_existing_tables:
    # Run create and fill queries. We will run them simultaneously for both servers, to save time.
    create_queries = []
    for template, tolerate_on_reference in create_query_templates:
        create_queries += [
            (q, tolerate_on_reference) for q in substitute_parameters([template])
        ]

    if args.table_engine:
        # The same rewritten statements run on every server.
        try:
            rewritten, tables = iceberg_engine.rewrite_setup_queries(
                [q for q, _ in create_queries], args.table_engine, test_name, args.binary[-1]
            )
        except iceberg_engine.IcebergRewriteError as e:
            raise Exception(
                f"{e}. If the test cannot run on Iceberg tables, add it with the reason to "
                'tests/performance/iceberg_skip_list.txt, or mark it <test iceberg="0">'
            ) from e
        create_queries = [(q, tolerate) for q, (_, tolerate) in zip(rewritten, create_queries)]
        print(f"table-engine\t{args.table_engine}\t{len(tables)}")
        if not tables:
            print(f"skipped\tTest creates no MergeTree or Memory table to run with --table-engine {args.table_engine}.")
            sys.exit(0)
        # The measured lightweight updates of the rewritten tables too.
        for q_item in test_queries:
            if q_item["kind"] == "sql" and not q_item["disabled"]:
                q_item["statements"] = [
                    iceberg_engine.rewrite_update(q, args.binary[-1], tables) for q in q_item["statements"]
                ]

    # Disallow temporary tables, because the clickhouse_driver reconnects on
    # errors, and temporary tables are destroyed. We want to be able to continue
    # after some errors.
    for q, _ in create_queries:
        if re.search("create temporary table", q, flags=re.IGNORECASE):
            print(f"Temporary tables are not allowed in performance tests: '{q}'", file=sys.stderr)
            sys.exit(1)

    # The settings of the setup statements, on top of the settings of the connection.
    setup_settings = {}
    if args.table_engine:
        # Every server fills its own tables, and gets the same data files only from a fill in one thread.
        setup_settings.update(iceberg_engine.SETUP_SETTINGS)
    if coverage:
        setup_settings["max_execution_time"] = 0

    def do_create(connection, index, queries):
        for q, tolerate_on_reference in queries:
            try:
                connection.execute(q, settings=setup_settings)
                print(f"create\t{index}\t{connection.last_query.elapsed}\t{tsv_escape(q)}")
            except Exception:
                # Failures on any server other than the reference (connection 0), or of setup queries without the opt-out, stay fatal.
                if index != reference or not (tolerate_on_reference or args.long):
                    raise

                message = (
                    "setup query failed on the reference server and is tolerated "
                    f"by {'--long' if args.long else f'do_not_check_in_pr matching --pr-number {args.pr_number}'}, "
                    f"running the test on the new server only: {tsv_escape(q)[:200]}"
                )
                tolerated_setup_diagnostics.append(f"{message}\n{traceback.format_exc()}")
                setup_error_on_connection[index] = message
                break

    # Daemon threads with `--long` let a terminated process exit during setup.
    threads = [
        SafeThread(target=do_create, args=(all_connections[i], i, create_queries), daemon=args.long)
        for i in setup_connections
    ]

    for t in threads:
        t.start()

    # SafeThread.join() re-raises the worker's exception, so join every thread
    # before reporting: a diagnostic queued by one thread must not be lost to
    # another thread's failure, and the list must not be read while a thread
    # can still append to it.
    setup_exception = None
    for t in threads:
        try:
            t.join()
        except BaseException as e:
            if setup_exception is None:
                setup_exception = e

    for diagnostic in tolerated_setup_diagnostics:
        print(f"tolerated-setup-error\t{tsv_escape(diagnostic)}")

    if setup_exception is not None:
        # Flush before raising so the diagnostics reach the raw .tsv even though
        # we are about to exit through an unhandled exception.
        sys.stdout.flush()
        raise setup_exception

    reportStageEnd("create")

if coverage:
    coverage.stop()

# The servers hold the same data only when the setup generates it deterministically.
compare_results = not any(nondeterministic_data(q or "") for q, _ in create_query_templates)


def purge_jemalloc_on_all_connections(reason):
    def purge_one(indexed_conn):
        conn_index, c = indexed_conn
        try:
            c.execute("SYSTEM JEMALLOC PURGE")
            return f"purging jemalloc arenas\t{conn_index}\t{c.last_query.elapsed}\t{reason}"
        except KeyboardInterrupt:
            raise
        except:
            return None
    for line in purge_pool.map(purge_one, enumerate(all_connections)):
        if line:
            print(line)


if args.jemalloc_purge != "disabled":
    purge_jemalloc_on_all_connections("after-fill")

# A connection whose settings failed replays them with every query (see
# `setup_error_on_connection`), so the merge control skips it.
if stop_merges:
    for c in (all_connections[i] for i in setup_connections):
        c.execute("SYSTEM STOP MERGES")
    # The stop only cancels the running merges, each of them notices it at its
    # next check, so wait until none is left before measuring anything.
    for c in (all_connections[i] for i in setup_connections):
        deadline = time.monotonic() + 300
        while c.execute("SELECT count() FROM system.merges")[0][0]:
            if time.monotonic() >= deadline:
                raise Exception("Merges are still running 300 s after SYSTEM STOP MERGES")
            time.sleep(0.1)
    reportStageEnd("stop-merges")


# Let's sync the data to avoid writeback affects performance
os.system("sync")
reportStageEnd("sync")

# By default, test all queries that are not disabled.
queries_to_run = [i for i, q in enumerate(test_queries) if not q["disabled"]]

if args.max_queries and not (args.soft_max_queries and run_all_queries):
    # If specified, test a limited number of queries chosen at random.
    queries_to_run = random.sample(
        queries_to_run, min(len(queries_to_run), args.max_queries)
    )

if args.queries_to_run:
    # Run the specified queries.
    queries_to_run = args.queries_to_run

# Run test queries.
profile_total_seconds = 0
# A failed query is reported by a `run-error` line and skipped; the test still exits non-zero.
failed_queries = []


def fail_query(query_index, server, e):
    summary = getattr(e, "message", None) or str(e)
    print(f"run-error\t{query_index}\t{server}\t{tsv_escape(summary.splitlines()[0])}")
    sys.stdout.flush()
    failed_queries.append(query_index)


def report_reference_timeout(query_index, stage, budget):
    """An SQL query that only reads (see `is_read_only`) and ran out of its time limit on the
    reference server only is not an error: it is measured on the tested servers, as a `partial`
    query. `ci/jobs/performance_tests.py` turns this line into a warning of the report. `stage` is
    `prewarm` or `run`. A query that writes and a shell query are not treated this way: cut by
    the time limit, they can leave the reference server in another state than the tested ones,
    and the queries after them would compare different data, so the test stops with an error."""
    print(f"reference-timeout\t{query_index}\t{stage}\t{budget}")
    sys.stdout.flush()


def print_query_rows(rows):
    """Write the measured runs of a query, see `query_rows`."""
    for _, row in rows:
        print(row)


for query_index in queries_to_run:
    q_item = test_queries[query_index]
    query_prefix = f"{test_name}.query{query_index}"

    # We have some crazy long queries (about 100kB), so trim them to a sane
    # length. This means we can't use query text as an identifier and have to
    # use the test name + the test-wide query index.
    query_display_name = query_display(q_item)
    if len(query_display_name) > 1000:
        query_display_name = f"{query_display_name[:1000]}...({query_index})"

    print(f"display-name\t{query_index}\t{tsv_escape(query_display_name)}")
    if not query_writes(q_item):
        print(f"read-only\t{query_index}")

    if coverage:
        def execute_coverage_query(run):
            execute_query_group(
                all_connections[0], q_item["statements"],
                f"{query_prefix}.coverage{run}",
                {"max_execution_time": 0},
            )

        coverage.collect_query(query_index, execute_coverage_query)
        print(f"coverage-query\t{query_index}\t{1 + args.coverage_warm_runs}")
        continue

    if args.jemalloc_purge in ("before-each-query", "before-each-run"):
        purge_jemalloc_on_all_connections(f"before-query-{query_index}")

    # Prewarm: run once on both servers. Helps to bring the data into memory,
    # precompile the queries, etc.
    # A query might not run on the old server if it uses a function added in the
    # new one. We want to run them on the new server only, so that the PR author
    # can ensure that the test works properly. Remember the errors we had on
    # each server.
    # A connection whose tolerated (do_not_check_in_pr) setup query failed
    # starts out already failed for every query, so the partial
    # ("backward-incompatible") machinery excludes it from the comparison.
    query_error_on_connection = list(setup_error_on_connection)
    prewarm_exceptions = {}
    # (rows, digest) of the prewarm result per server, see `result_digest`.
    prewarm_digests = {}
    for conn_index, c in enumerate(all_connections):
        if query_error_on_connection[conn_index]:
            continue
        try:
            prewarm_id = f"{query_prefix}.prewarm0"

            if q_item["kind"] == "shell":
                # A failing shell script on the old server (e.g. it uses a tool
                # option added in the new build) is handled the same way as a
                # failing SQL query: the run continues on the rest of the servers.
                prewarm_elapsed = run_shell_query(
                    conn_index, q_item["script"], args.prewarm_max_query_seconds
                )
            else:
                prewarm_results = [] if args.result_digest else None
                try:
                    # During the warm-up runs, we will also:
                    # * detect queries that are exceedingly long, to fail fast,
                    # * collect profiler traces, which might be helpful for analyzing
                    #   test coverage. We disable profiler for normal runs because
                    #   it makes the results unstable.
                    prewarm_elapsed = execute_query_group(
                        c,
                        q_item["statements"],
                        prewarm_id,
                        {
                            "max_execution_time": args.prewarm_max_query_seconds,
                            "query_profiler_real_time_period_ns": 10000000,
                            "query_profiler_cpu_time_period_ns": 10000000,
                            "metrics_perf_events_enabled": 1,
                            "memory_profiler_step": "4Mi",
                        },
                        prewarm_results,
                    )
                except clickhouse_driver.errors.Error as e:
                    # Add query id to the exception to make debugging easier.
                    e.args = (prewarm_id, *e.args)
                    e.message = prewarm_id + ": " + e.message
                    raise

            print(
                f"prewarm\t{query_index}\t{prewarm_id}\t{conn_index}\t{prewarm_elapsed}"
            )
            if args.result_digest and q_item["kind"] == "sql":
                # Outside of the prewarm time and before the measured runs.
                digest_settings = {"max_execution_time": args.prewarm_max_query_seconds}
                try:
                    digest = query_digest(c, q_item, query_prefix, digest_settings, prewarm_results)
                except Exception as e:
                    # E.g. the query cannot be a subquery (two columns of the same name): it is not
                    # compared, but it is measured. The reason is in the raw output.
                    print(f"result-digest-skipped\t{query_index}\t{conn_index}\t{tsv_escape(str(e).splitlines()[0] if str(e) else type(e).__name__)}")
                    digest = None
                # Only the digest survives into the measured runs.
                prewarm_results = None
                if digest is not None:
                    prewarm_digests[conn_index] = digest
                    print(f"result-digest\t{query_index}\t{conn_index}\t{digest[0]}\t{digest[1]}")
        except KeyboardInterrupt:
            raise
        except BaseException as e:
            # FIXME the driver reconnects on error and we lose settings, so this
            # might lead to further errors or unexpected behavior.
            query_error_on_connection[conn_index] = traceback.format_exc()
            prewarm_exceptions[conn_index] = e
            continue

    prewarm_results = None

    # Report all errors that occurred during prewarm and decide what to do next.
    # A failure on a tested server fails the query; a failure on the reference
    # only runs the query on the rest of them.
    reference_timed_out = (
        is_read_only(q_item) and reference is not None and is_timeout(prewarm_exceptions.get(reference))
    )
    no_errors = []
    for i, e in enumerate(query_error_on_connection):
        if e:
            # A tolerated (do_not_check_in_pr) setup failure is inherited by
            # every query of the test and was already reported once, above. It
            # must not be repeated on this test's stderr, which the report stage
            # turns into Run Errors rows. An error the query produced itself is
            # still reported there, except a timeout on the reference, which is
            # a warning.
            if i == reference and reference_timed_out:
                report_reference_timeout(query_index, "prewarm", args.prewarm_max_query_seconds)
            elif setup_error_on_connection[i] is None:
                print(e, file=sys.stderr)
        else:
            no_errors.append(i)

    # A failure (error or timeout) of a tested server fails the test, whatever the reference did.
    tested_failure = next((i for i, e in enumerate(query_error_on_connection) if e and i != reference), None)
    if tested_failure is not None:
        fail_query(query_index, tested_failure, prewarm_exceptions[tested_failure])
        continue

    # A query that writes and was cut by its time limit on the reference leaves the reference with
    # other data than the tested servers, so the queries after it cannot be compared: the test
    # stops here, as it does for such a timeout in a measured run. With `--long` the query is
    # `partial`, as any reference-only error.
    if (
        not args.long
        and q_item["kind"] == "sql"
        and not is_read_only(q_item)
        and reference is not None
        and is_timeout(prewarm_exceptions.get(reference))
    ):
        fail_query(query_index, reference, prewarm_exceptions[reference])
        raise Exception(
            f"Query {query_prefix} writes and ran out of its time limit on the reference server "
            "in the prewarm run: the servers no longer hold the same data, the test is stopped."
        )

    # A shell-script query is a benchmark we control end to end, so -- unlike an
    # SQL query that may legitimately use a function missing from the old server
    # -- it is expected to run on every server. If it fails on any of them the
    # comparison is meaningless. Previously such a failure was swallowed as a
    # "partial" query: the run continued on whatever server survived and the
    # query was dropped from the report and CIDB with no error anywhere (empty
    # run-errors.tsv, green job), so a broken shell test looked like it simply
    # produced no data. Fail loudly instead, and echo the captured error from
    # each failing server to stdout as a `run-error` line so it survives in the
    # archived per-test raw .tsv (the per-test stderr log is not uploaded).
    # compare.sh parses raw .tsv by known leading tag and ignores the rest, so
    # adding this tag is safe. The policy above already failed the test for a
    # tested-side error; with `--long`, a reference-only error is `partial`.
    if not args.long and q_item["kind"] == "shell" and len(no_errors) < len(all_connections):
        failed = []
        for i, e in enumerate(query_error_on_connection):
            if e:
                failed.append(i)
                print(f"run-error\t{query_index}\t{i}\t{tsv_escape(e)}")
        # Flush before raising so the diagnostics reach the raw .tsv even though
        # we are about to exit through an unhandled exception.
        sys.stdout.flush()
        raise Exception(
            f"Shell query {query_prefix} failed on server(s) {failed}: a shell "
            "performance test must run on all servers to be comparable. See the "
            "'run-error' lines in the raw output for the captured stderr."
        )

    if len(no_errors) == 0:
        continue
    elif len(no_errors) < len(all_connections):
        print(f"partial\t{query_index}\t{no_errors}")
    elif (
        compare_results
        and len(prewarm_digests) == len(all_connections) > 1
        and len(set(prewarm_digests.values())) > 1
        and not any(NONDETERMINISTIC_QUERY.search(s) or has_unseeded_generate_random(s) for s in q_item["statements"])
    ):
        # The servers returned different results. A difference is reported only
        # when the old server repeats its own result: a query can be
        # nondeterministic in a way the expression above does not recognize.
        # Reported, not an error: a pull request that fixes a result changes it.
        try:
            repeated = query_digest(
                all_connections[0], q_item, f"{query_prefix}.repeat", {"max_execution_time": args.prewarm_max_query_seconds}
            )
        except Exception as e:
            repeated = None
            print(f"result-digest-skipped\t{query_index}\t0\t{tsv_escape(str(e).splitlines()[0] if str(e) else type(e).__name__)}")
        if repeated is not None and repeated != prewarm_digests[0]:
            print(f"result-nondeterministic\t{query_index}")
        elif repeated is not None:
            rows = "\t".join(str(prewarm_digests[i][0]) for i in range(len(all_connections)))
            print(f"result-mismatch\t{query_index}\t{rows}")

    this_query_connections = [all_connections[index] for index in no_errors]

    # Now, perform measured runs.
    # Track the time spent by the client to process this query, so that we can
    # notice the queries that take long to process on the client side, e.g. by
    # sending excessive data.
    start_seconds = time.perf_counter()
    server_seconds = 0
    profile_seconds = 0
    threshold_seconds = 0.0
    run = 0
    failed_run = None
    # (server, `query` row) of each measured run, written when the query ends: the runs of a
    # reference that timed out are left out, and so are, with `--long`, all runs of a query that
    # failed midway.
    query_rows = []
    # The wall time of the runs on the reference, and the part of it that is not in the client time
    # of the query, because the reference timed out and its runs were dropped.
    reference_wall_seconds = 0.0
    dropped_reference_seconds = 0.0
    accept_reference_timeout = is_read_only(q_item)

    # Arrays of run times for each connection.
    all_server_times = []
    for conn_index, c in enumerate(this_query_connections):
        all_server_times.append([])

    # Run counts at which the precision stop condition is evaluated past the
    # ordinary cap, for fast queries only: computing the threshold is not free,
    # and the precision gained per extra run diminishes, so check sparsely.
    fast_check_points = sorted(
        set(p for p in (8, 10, 14, 20, 30) if args.cap < p < args.cap_fast)
        | {args.cap_fast}
    )
    is_fast_query = False

    while True:
        run_id = f"{query_prefix}.run{run}"

        if args.jemalloc_purge == "before-each-run":
            purge_jemalloc_on_all_connections(f"before-{run_id}")

        # Alternate the server order each measured run (L,R,R,L,L,R,...) so that
        # the post-query / pre-purge idle time averages out between connections.
        conn_order = list(enumerate(this_query_connections))
        if run % 2 == 1:
            conn_order = list(reversed(conn_order))

        timeouts = []
        # Whether a query that only reads timed out on the reference in this run, without `--long`:
        # the tested servers keep running.
        reference_timeout = False
        for conn_index, c in conn_order:
            # conn_index addresses this_query_connections (the servers that
            # survived prewarm); map it back to the real server to pick the right
            # binary/ports for a shell query.
            server_index = no_errors[conn_index]
            attempt_start_seconds = time.perf_counter()
            if q_item["kind"] == "shell":
                try:
                    elapsed = run_shell_query(
                        server_index, q_item["script"], args.max_query_seconds
                    )
                except KeyboardInterrupt:
                    raise
                except Exception as e:
                    elapsed = censored_elapsed(e, args.max_query_seconds)
                    if elapsed is None:
                        if args.long:
                            failed_run = (server_index, e)
                            break
                        print_query_rows(query_rows)
                        raise Exception(f"{run_id}: {e}")
                    timeouts.append(server_index)
            else:
                try:
                    elapsed = execute_query_group(
                        c,
                        q_item["statements"],
                        run_id,
                        {"max_execution_time": args.max_query_seconds},
                    )
                except clickhouse_driver.errors.Error as e:
                    elapsed = censored_elapsed(e, args.max_query_seconds)
                    if elapsed is None:
                        if args.long:
                            failed_run = (server_index, e)
                            break
                        if server_index == reference and accept_reference_timeout and is_timeout(e):
                            reference_timeout = True
                            reference_wall_seconds += time.perf_counter() - attempt_start_seconds
                            continue
                        print_query_rows(query_rows)
                        # Add query id to the exception to make debugging easier.
                        e.args = (run_id, *e.args)
                        e.message = run_id + ": " + e.message
                        raise
                    timeouts.append(server_index)

            if server_index == reference:
                reference_wall_seconds += time.perf_counter() - attempt_start_seconds
            all_server_times[conn_index].append(elapsed)

            server_seconds += elapsed
            query_rows.append((server_index, f"query\t{query_index}\t{run_id}\t{server_index}\t{elapsed}"))

            if elapsed > args.max_query_seconds:
                # Do not stop processing pathologically slow queries,
                # since this may hide errors in other queries.
                print(
                    f"The query no. {query_index} is taking too long to run ({elapsed} s)",
                    file=sys.stderr,
                )

        if failed_run:
            break
        if reference_timeout:
            # From here on the query is `partial`: it runs on the tested servers only, and the
            # runs the reference completed do not count.
            dropped = no_errors.index(reference)
            server_seconds -= sum(all_server_times[dropped])
            dropped_reference_seconds = reference_wall_seconds
            del no_errors[dropped], this_query_connections[dropped], all_server_times[dropped]
            query_rows = [row for row in query_rows if row[0] != reference]
            report_reference_timeout(query_index, "run", args.max_query_seconds)
            print(f"partial\t{query_index}\t{no_errors}")
        if any(i != reference for i in timeouts):
            failed_run = (next(i for i in timeouts if i != reference), "timed out on the tested server")
            break

        # Be careful with the counter, after this line it's the next iteration
        # already.
        run += 1

        avg_time_per_server = server_seconds / len(this_query_connections)

        # Precision-targeted adaptive run policy: do at least --min-runs runs
        # per server (each individual run is still bounded by
        # --max-query-seconds), then stop as soon as the noise threshold of this
        # query drops to --tau, or a cap on the number of runs is reached:
        # --cap runs normally, --cap-fast runs for fast queries (they are cheap
        # to rerun and, in relative terms, the noisiest). The escape from
        # pathologically slow queries — stop once the cumulative time per server
        # reaches 30 seconds (three budgets with `--long`) — takes precedence over the --min-runs floor, so a
        # e.g. 12 s query stops after 3 runs instead of burning 5 x 12 s x 2.
        if avg_time_per_server >= (3 * args.max_query_seconds if args.long else 30):
            break

        if run < args.min_runs:
            continue

        # The precision stop needs exactly two servers to compare; partial
        # queries just run to the caps.
        if len(all_server_times) == 2 and (
            run <= args.cap or run in fast_check_points
        ):
            # Connection 0 is the "left" (old) server. The computation takes
            # real wall time (10,000 shuffles in pure python at the sampled
            # checkpoints), which must not leak into the query's client time.
            threshold_start_seconds = time.perf_counter()
            threshold = stat_threshold(all_server_times[0], all_server_times[1])
            threshold_seconds += time.perf_counter() - threshold_start_seconds
            if threshold is not None and threshold <= args.tau:
                break

        if run < args.cap:
            continue
        if run == args.cap:
            is_fast_query = (
                max(ch_median(t) for t in all_server_times)
                < args.fast_query_seconds
            )
        if not is_fast_query or run >= args.cap_fast:
            break

    if failed_run:
        fail_query(query_index, *failed_run)
        continue
    print_query_rows(query_rows)

    client_seconds = time.perf_counter() - start_seconds - threshold_seconds - dropped_reference_seconds
    print(f"client-time\t{query_index}\t{client_seconds}\t{server_seconds}")
    median = [statistics.median(t) for t in all_server_times]
    print(f"median\t{query_index}\t{median[0]}")

    # The runs for the code placement check, see --code-placement-runs. They come after the measured runs
    # and are not a part of the client time above. An error here fails the test like one in a profile run:
    # the rerun then confirms nothing, and the change keeps its verdict.
    if args.code_placement_runs > 0 and len(this_query_connections) == 2 and q_item["kind"] == "sql":
        code_placement_start_seconds = time.perf_counter()
        for code_placement_run in range(args.code_placement_runs):
            if time.perf_counter() - code_placement_start_seconds > args.code_placement_seconds:
                break
            conn_order = list(enumerate(this_query_connections))
            if code_placement_run % 2 == 1:
                conn_order = list(reversed(conn_order))
            for kind, kind_settings in CODE_PLACEMENT_RUN_KINDS:
                run_id = f"{query_prefix}.{kind}{code_placement_run}.{code_placement_token}"
                same_repetitions = None  # as many as the first server needed
                for conn_index, c in conn_order:
                    repetitions = 0
                    code_placement_elapsed = 0
                    while True:
                        try:
                            code_placement_elapsed += execute_query_group(
                                c,
                                q_item["statements"],
                                run_id,
                                {"max_execution_time": args.max_query_seconds, **kind_settings},
                            )
                        except clickhouse_driver.errors.Error as e:
                            e.args = (run_id, *e.args)
                            e.message = run_id + ": " + e.message
                            raise
                        repetitions += 1
                        if same_repetitions is not None:
                            if repetitions >= same_repetitions:
                                break
                        elif (
                            kind != "cpu"
                            or code_placement_elapsed >= CODE_PLACEMENT_MIN_PROFILE_SECONDS
                            or repetitions >= CODE_PLACEMENT_MAX_REPETITIONS
                        ):
                            break
                    same_repetitions = repetitions
                    print(
                        f"code-placement\t{query_index}\t{run_id}\t{no_errors[conn_index]}"
                        f"\t{repetitions}\t{code_placement_elapsed}"
                    )

    # Run additional profiling queries to collect profile data, by default only if test times appeared to be different.
    # We have to do it after normal runs because otherwise it will affect test statistics too much
    if len(all_server_times) != 2:
        continue

    if len(all_server_times[0]) < 3:
        # Don't fail if for some reason there are not enough measurements.
        continue

    pvalue = stats.ttest_ind(
        all_server_times[0], all_server_times[1], equal_var=False
    ).pvalue
    # Keep this consistent with the value used in report. Should eventually move
    # to (median[1] - median[0]) / min(median), which is compatible with "times"
    # difference we use in report (max(median) / min(median)).
    relative_diff = (median[1] - median[0]) / median[0]
    print(f"diff\t{query_index}\t{median[0]}\t{median[1]}\t{relative_diff}\t{pvalue}")
    if not profile_all_queries and (
        abs(relative_diff) < ignored_relative_change or pvalue > 0.05
    ):
        continue

    if q_item["kind"] == "shell":
        # The server-side profiler runs cannot be attributed to a shell script
        # (there is no single query to profile), so we stop after reporting the
        # timing difference.
        continue

    # Perform profile runs for fixed amount of time. Don't limit the number
    # of runs, because we also have short queries.
    profile_start_seconds = time.perf_counter()
    run = 0
    profile_budget_reached = False
    while (
        not profile_budget_reached
        and time.perf_counter() - profile_start_seconds < args.profile_seconds
    ):
        run_id = f"{query_prefix}.profile{run}"

        for conn_index, c in enumerate(this_query_connections):
            run_start_seconds = time.perf_counter()
            try:
                profile_elapsed = execute_query_group(
                    c,
                    q_item["statements"],
                    run_id,
                    {
                        "query_profiler_real_time_period_ns": 10000000,
                        "query_profiler_cpu_time_period_ns": 10000000,
                        "metrics_perf_events_enabled": 1,
                        # Allocation sampling can make a query orders of magnitude
                        # slower, so each statement of a run is bounded by the
                        # profiling budget; a multi-statement item takes a multiple.
                        "max_execution_time": args.profile_seconds,
                        "memory_profiler_sample_probability": 0.1,
                        "jemalloc_enable_profiler": 1,
                        "jemalloc_collect_profile_samples_in_trace_log": 1,
                    },
                )
            except clickhouse_driver.errors.ServerException as e:
                if e.code != TIMEOUT_EXCEEDED:
                    e.args = (run_id, *e.args)
                    e.message = run_id + ": " + e.message
                    raise
                # The samples taken before the budget ran out are in `trace_log`;
                # the `profile` row below is what joins them into the report.
                profile_elapsed = time.perf_counter() - run_start_seconds
                profile_budget_reached = True
                print(
                    f"profile-timeout\t{query_index}\t{run_id}\t{conn_index}"
                    f"\t{profile_elapsed}"
                )
            except clickhouse_driver.errors.Error as e:
                # Add query id to the exception to make debugging easier.
                e.args = (run_id, *e.args)
                e.message = run_id + ": " + e.message
                raise
            print(f"profile\t{query_index}\t{run_id}\t{conn_index}\t{profile_elapsed}")

        run += 1

    profile_total_seconds += time.perf_counter() - profile_start_seconds

print(f"profile-total\t{profile_total_seconds}")

reportStageEnd("run")

# Start merges before the teardown: a drop query such as `ALTER TABLE ... DROP INDEX`
# creates a mutation and waits for it, and mutations do not run while merges are stopped.
if stop_merges:
    for c in (all_connections[i] for i in setup_connections):
        c.execute("SYSTEM START MERGES")

# Run drop queries
teardown_clean = True
if (not args.long or coverage) and not args.keep_created_tables and not args.use_existing_tables:
    teardown_clean = teardown()
    reportStageEnd("drop-2")

for name in failpoint_disables:
    disable_enabled_failpoints([name])

# Also disable any failpoints the XML did not explicitly disable.
disable_enabled_failpoints()

if failed_queries:
    print(f"{len(failed_queries)} queries failed, see the 'run-error' lines", file=sys.stderr)
    sys.exit(1)
if not teardown_clean:
    sys.exit(1)

if coverage:
    coverage.finish(all_connections[0].settings)
