import argparse
import datetime
import json
import os
import random
import re
import subprocess
import time
import traceback
import zlib
from collections.abc import Mapping
from pathlib import Path

from ci.jobs.ci_utils import SANITIZERS
from ci.jobs.scripts.bugfix_validation import (
    bugfix_build_types,
    download_master_builds,
    find_master_builds,
)
from ci.jobs.scripts.cidb_cluster import CIDBCluster
from ci.jobs.scripts.clickhouse_proc import ClickHouseProc
from ci.jobs.scripts.test_selection_manifest import (
    SELECTION_MANIFEST,
    selection_manifest,
)
from ci.jobs.scripts.find_tests import GitHubUnavailableError, Targeting
from ci.jobs.scripts.functional_tests.export_coverage import CoverageExporter
from ci.jobs.scripts.functional_tests_results import FTResultsProcessor
from ci.jobs.scripts.workflow_hooks.pr_labels_and_category import Labels
from ci.praktika.cidb import CIDBTimeoutError
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.utils import MetaClasses, Shell, Utils

temp_dir = f"{Utils.cwd()}/ci/tmp"

# Substrings identifying a sanitizer build in a build type ("amd_asan_ubsan"),
# a job parameter string ("amd_asan_ubsan, distributed plan, parallel"), or a
# job name. Sanitizer builds get the tighter server memory cap (see the
# `set_memory_ratio` logic in `main`).

# Full stacktrace dumps `clickhouse-test` writes on an abort (hung check,
# server died, per-test timeout). Names must match `SQL_STACKTRACES_LOG` and
# `C_STACKTRACES_LOG` in tests/clickhouse-test.
STACKTRACE_LOGS = ("sql_stacktraces.log", "c_stacktraces.log")


def collect_stacktrace_logs(cwd):
    """Existing stacktrace dumps under `cwd`, for attaching to the job result.

    `clickhouse-test` writes them relative to its own cwd, which is the repo
    root for this job (the test command has no `cd`, unlike fast_test's). They
    exist only after an abort, so a green run yields nothing.
    """
    return [
        str(Path(cwd) / name) for name in STACKTRACE_LOGS if (Path(cwd) / name).exists()
    ]


def stateless_memory_limit(source):
    """Per-test cgroup memory limit (`clickhouse-test --memory-limit`) for a run
    identified by `source` (a build type, job-parameter string, or job name).

    Sanitizer clients are memory-heavy (~500 MiB RSS each), so a test running
    ~10 concurrent clients needs 10 GiB or the per-test cgroup OOM-kills them
    mid-test. Every sanitizer build gets 10 GiB, others 5 GiB. Match via
    `SANITIZERS`, not the literal `asan_ubsan` substring: the `tsan`/`msan` lanes
    (and the private `amd_ubsan` lane, an ASan+UBSan binary) lack that substring.
    """
    return 10 * 2**30 if any(san in source for san in SANITIZERS) else 5 * 2**30


# Fraction of the job budget one stateful-prep statement may take. Derived from
# the budget rather than fixed so it follows a retuned job timeout.
STATEFUL_PREP_STEP_TIMEOUT_RATIO = 0.35


def stateful_prep_step_timeout(info):
    """Per-statement bound for `prepare_stateful_data`, in seconds.

    None on a local run, which leaves the prep unbounded. `JOB_CONFIG` survives
    serialization as a plain dict, so it is read as a mapping.
    """
    if info.is_local_run:
        return None
    job_config = info.job_config
    job_timeout = (
        job_config.get("timeout")
        if isinstance(job_config, Mapping)
        else getattr(job_config, "timeout", None)
    )
    if not isinstance(job_timeout, (int, float)) or job_timeout <= 0:
        raise RuntimeError(
            f"Cannot derive the stateful prep bound: job timeout is [{job_timeout!r}]"
        )
    return int(job_timeout * STATEFUL_PREP_STEP_TIMEOUT_RATIO)


class JobStages(metaclass=MetaClasses.WithIter):
    INSTALL_CLICKHOUSE = "install"
    START = "start"
    TEST = "test"
    DIAGNOSTICS = "diagnostics"
    CHECK_ERRORS = "check_errors"
    COLLECT_LOGS = "collect_logs"
    COLLECT_COVERAGE = "collect_coverage"


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run ClickHouse functional tests (CI job)"
    )
    parser.add_argument(
        "--options",
        help="Comma-separated options. Examples: parallel|sequential|BATCH_NUM/BATCH_TOT|s3 storage|DBReplicated|azure|AsyncInsert|SimpleReplicatedMergeTree|BugfixValidation|coverage|clock offset",
        default="",
    )
    parser.add_argument(
        "--param",
        help="Optional start stage: install|start|test|check_errors|collect_logs|collect_coverage",
        default=None,
    )
    parser.add_argument(
        "--test",
        help="Optional. Space-separated test name patterns",
        default=[],
        nargs="+",
        action="extend",
    )
    parser.add_argument(
        "--count",
        help="Optional. Number of times to repeat each test",
        default=None,
        type=int,
    )
    parser.add_argument(
        "--path",
        help="Optional. Path to a directory that contains the clickhouse binary",
        type=str,
        default="",
    )
    parser.add_argument(
        "--workers",
        help="Optional. Number of parallel workers for the test runner. Default: automatically computed from CPU count and job type",
        default=None,
    )
    parser.add_argument(
        "--debug",
        help="Optional. Open clickhouse-client console after test run",
        default=False,
        action="store_true",
    )
    return parser.parse_args()


# Mirror of the `--timeout` default and of `FLAKY_CHECK_LONG_TEST_TIMEOUT_MULTIPLIER` in
# `tests/clickhouse-test`, which is a script and cannot be imported. Only used to size the
# external safety net in `run_tests`, so a drift makes that net the wrong size, nothing worse.
CLICKHOUSE_TEST_DEFAULT_TIMEOUT = 600
FLAKY_CHECK_LONG_TEST_TIMEOUT_MULTIPLIER = 3
# What the run needs after the last per-test alarm fires: the workers stop, the server is
# checked and the results are written.
WIND_DOWN_MARGIN_SECONDS = 180


def run_tests(
    batch_num: int,
    batch_total: int,
    tests: list[str] | None = None,
    extra_args="",
    rerun_count=1,
    random_order=False,
    global_time_limit=0,
    build_type=None,
):
    test_output_file = f"{temp_dir}/test_result.txt"
    if batch_num and batch_total:
        extra_args += (
            f" --run-by-hash-total {batch_total} --run-by-hash-num {batch_num-1}"
        )
    if "--no-shard" not in extra_args:
        extra_args += " --shard"
    if "--no-zookeeper" not in extra_args:
        extra_args += " --zookeeper"
    # Remove --report-logs-stats, it hides sanitizer errors in def reportLogStats(args): clickhouse_execute(args, "SYSTEM FLUSH LOGS")
    # Bugfix validation runs several builds per job, so size the limit from the
    # tested `build_type` over the job name (else a master-side memory-limit
    # failure would be inverted as a reproduced bug).
    limit_source = build_type if build_type is not None else Info().job_name
    memory_limit = stateless_memory_limit(limit_source)
    # Hand the time budget to `clickhouse-test` itself via `--global_time_limit`
    # so it stops *gracefully* between tests and exits with
    # `GLOBAL_TIME_LIMIT_EXIT_CODE` - reported as a benign "time limit reached"
    # rather than "Server died". The external `Shell.run` timeout below is kept
    # only as a larger safety net: it sends SIGTERM to the whole process group
    # and so should fire only for a genuinely frozen process, not pre-empt the
    # graceful stop.
    global_time_limit_arg = (
        f" --global_time_limit {global_time_limit}" if global_time_limit > 0 else ""
    )
    test_list_arg = ""
    if tests:
        # A file, not argv: `bash -c` gets the whole command as one argument, which Linux caps at 128 KiB.
        test_list_file = f"{temp_dir}/test_list.txt"
        Path(test_list_file).write_text(
            "".join(f"{test}\n" for test in tests), encoding="utf-8"
        )
        test_list_arg = f'--test-list-file "{test_list_file}"'
    # `set -o pipefail` is required so that the pipeline's exit code reflects
    # `clickhouse-test`'s exit code rather than `tee`'s. Without it, a non-zero
    # exit from `clickhouse-test` is silently swallowed by `tee` returning 0.
    command = f"set -o pipefail; clickhouse-test --testname --check-zookeeper-session --hung-check --memory-limit {memory_limit} --trace \
                --capture-client-stacktrace --queries ./tests/queries --test-runs {rerun_count}{global_time_limit_arg} \
                {extra_args} \
                --queries ./tests/queries {('--order=random' if random_order else '')} {test_list_arg} | ts '%Y-%m-%d %H:%M:%S' \
                | tee -a \"{test_output_file}\""
    if Path(test_output_file).exists():
        Path(test_output_file).unlink()
    # Allow a margin over the graceful budget for the run to wind down before the
    # external hard kill engages. The last in-flight test can be deep inside its
    # own per-test alarm window when the deadline is reached: `clickhouse-test`
    # arms that alarm as `int(timeout * 1.1) + 60` (720s with the default
    # `--timeout 600`), after which it stops gracefully. The margin must exceed
    # that bound (plus the worker shutdown wind-down) so the external SIGTERM
    # fires only for a genuinely frozen process and never pre-empts the graceful
    # `GLOBAL_TIME_LIMIT_EXIT_CODE` stop (which would be reported as "Server died").
    #
    # In a flaky check without `--no-self-parallel` (so not the targeted check) a
    # `long` test run by the parallel workers gets
    # `FLAKY_CHECK_LONG_TEST_TIMEOUT_MULTIPLIER` times `--timeout`, so its alarm
    # window - and with it the margin the graceful stop needs - grows by the same
    # factor. Derived rather than written out, so the two cannot drift apart; for
    # every other job, the targeted check included, this is the same 900s the
    # margin has always been.
    per_test_timeout = CLICKHOUSE_TEST_DEFAULT_TIMEOUT
    if "--flaky-check" in extra_args and "--no-self-parallel" not in extra_args:
        per_test_timeout *= FLAKY_CHECK_LONG_TEST_TIMEOUT_MULTIPLIER
    outer_timeout = (
        global_time_limit + int(per_test_timeout * 1.1) + 60 + WIND_DOWN_MARGIN_SECONDS
        if global_time_limit > 0
        else None
    )
    return Shell.run(command, verbose=True, timeout=outer_timeout)


OPTIONS_TO_INSTALL_ARGUMENTS = {
    "s3 storage": "--s3-storage",
    "DBReplicated": "--db-replicated",
    "DatabaseOrdinary": "--db-ordinary",
    "wide parts enabled": "--wide-parts",
    "ParallelReplicas": "--parallel-rep",
    "plan-based": "--parallel-rep-plan-based",
    "distributed plan": "--distributed-plan",
    "azure": "--azure",
    "AsyncInsert": " --async-insert",
    "SimpleReplicatedMergeTree": " --simple-replicated-merge-tree",
    "BugfixValidation": " --bugfix-validation",
    "db disk": "--remote-database-disk",
}

# Runner flags that change how a test executes rather than which tests are
# selected. The diagnostics rerun must keep them to reproduce the failure.
DIAGNOSTICS_MODE_RUNNER_ARGUMENTS = (
    "--replicated-database",
    "--simple-replicated-merge-tree",
    "--s3-storage",
    "--azure-blob-storage",
    "--encrypted-storage",
)

OPTIONS_TO_TEST_RUNNER_ARGUMENTS = {
    "s3 storage": "--s3-storage --no-stateful",
    "ParallelReplicas": "--no-zookeeper --no-shard --no-parallel-replicas",
    "plan-based": "--parallel-replicas-plan-based",
    "AsyncInsert": " --no-async-insert",
    "SimpleReplicatedMergeTree": " --simple-replicated-merge-tree",
    "DBReplicated": " --no-stateful --replicated-database",
    "azure": " --azure-blob-storage --no-random-settings --no-random-merge-tree-settings",  # azurite is slow, with randomization it can be super slow
    "parallel": "--no-sequential",
    "sequential": "--no-parallel",
    "flaky check": "--flaky-check",
    "targeted": "--flaky-check --no-self-parallel",
}


AUTOPR_ARGUMENT = "--autopr"

# The bundled musl adds this many seconds to the realtime clocks of a process (and to the file times it sees).
# Every process of the job inherits it: the server, Keeper, and the clients run by the tests.
CLOCK_OFFSET_ENV = "MUSL_CLOCK_REALTIME_OFFSET"


def choose_clock_offset():
    """A random offset that moves the clocks to a time between 2038 and 2080.

    After 2038-01-19 a signed 32-bit `time_t` overflows (Y2038). The end is well before 2106, where `DateTime`
    overflows, so that tests adding years to `now()` stay in range.
    """
    begin = int(datetime.datetime(2038, 2, 1, tzinfo=datetime.timezone.utc).timestamp())
    end = int(datetime.datetime(2080, 1, 1, tzinfo=datetime.timezone.utc).timestamp())
    return random.randint(begin, end) - int(time.time())


def parallel_replicas_job_runs_autopr(sha):
    """Whether this run of a `ParallelReplicas` job swaps in the automatic parallel replicas profile.

    `automatic_parallel_replicas_mode` = 1 is the only mode that runs the cost model and replaces the
    plan with the parallel-replicas one. The settings randomizer only ever picks 0 or 2, and mode 2
    collects statistics without ever switching, so nothing else gives the plan rewrite broad
    coverage. The `ParallelReplicas` jobs therefore take the automatic mode every second run instead
    of it getting jobs of its own.

    Keyed off the commit rather than the clock so that a run is reproducible: the same commit always
    picks the same mode, and which mode ran is reported in the job's own result line.
    """
    # `_Environment.from_env` sets the SHA to "TEST" when the job runs without a CI environment.
    if not sha or sha == "TEST":
        return False
    return int(sha[:8], 16) % 2 == 1


def allow_oversubscription(options, test_options, is_flaky_check, is_targeted_check):
    """Whether this job may run more test workers than the runner has cores.

    A plain (non-sanitizer) binary or release job runs the whole suite, where every
    worker picks a different test and most tests are light, so oversubscribing the
    runner shortens the job without making any single test noticeably slower. The
    `release` full suite may be batched (`amd_release, parallel, 1/2`), which adds a
    third `N/M` option, so allow up to three options for these lanes.

    A flaky/targeted check is the opposite case: every worker runs the *same*
    changed test, so `--jobs N` multiplies that one test's resource use by `N`.
    For a heavy test (its own `max_threads`, large inserts, merges) that turns
    into self-contention, and the flaky check fails a test whose wall-clock time
    exceeds `TEST_MAX_RUN_TIME_IN_SECONDS` - so oversubscription decides the
    verdict. Keep those checks at the default concurrency, where per-iteration
    times are comparable to the other flaky-check jobs and the "too long"
    verdict reflects the test rather than how many copies of it were co-scheduled.
    """
    if is_flaky_check or is_targeted_check:
        return False
    return ("binary" in options or "release" in options) and len(test_options) <= 3


def invert_bugfix_validation_status(test_result: Result) -> bool:
    """Invert FAIL/OK in `test_result.results` for bugfix validation.

    On master HEAD a regression test for the bug is expected to FAIL; the
    inverter flips that to OK so the job reads as "bug reproduced".

    Returns True iff the bug did not reproduce on this arch (no-repro). In
    that case the caller must propagate `SKIPPED` to the top-level result so
    the per-arch job exits 0 without being counted as a validation by the
    `new_tests_check.py` post-hook (which uses strict `is_success`). This is
    the per-arch contract: a regression test that passes on master HEAD on
    one arch (e.g. an x86-only fix validated on aarch64 where the bug never
    existed) must not block the PR - another arch can still validate it.

    When the run ended in `Result.Status.ERROR` (runner did not finish,
    e.g. server crash without proper exit code, Python exception,
    infrastructure outage) the per-test list is empty or partial and the
    pre-inversion `ERROR` already tells the truth. Preserve it instead of
    overwriting with a validation verdict - an infra-induced failure is
    never counted as a validation. See #105789. A server crash caused by
    the regression test itself does NOT hit this guard: in bugfix
    validation `FTResultsProcessor` keeps the aborted-run culprit as
    `FAIL` (instead of demoting it to `ERROR` as in normal runs), so the
    crash is counted as a reproduction below.

    The aggregate check is not enough: `FTResultsProcessor` can leave the
    top-level status `OK` while still emitting `ERROR` per-test rows
    (parser failure for a single test, unexpected runner termination
    propagated as a row). A mix of `FAIL` + `ERROR` rows would otherwise
    set `has_failure = True` from the `FAIL` rows and call `set_success`,
    masking the `ERROR` and flipping the job to green. Treat any per-row
    `ERROR` the same as an aggregate `ERROR`. Mirrors the `has_error`
    dominant guard in `integration_test_job.py`.

    Rows produced by `check_fatal_messages_in_logs` (labelled `LOG_CHECK`:
    "Lost s3 keys", "OOM in dmesg", "Exception in test runner", etc.) are
    server-log / runner health checks, not test cases. A LOG_CHECK *failure*
    on the validated binary is itself evidence the bug reproduced (a crash /
    sanitizer assert / lost key triggered by the regression test), so it is
    flipped like a test failure. But a *clean* LOG_CHECK must stay `OK`: the
    absence of a fatal is not "failed to reproduce", and flipping it to
    `FAIL` is what produced the spurious xfail rows.
    """
    if test_result.status == Result.Status.ERROR or any(
        r.status == Result.Status.ERROR for r in test_result.results
    ):
        for r in test_result.results:
            r.set_label(Result.Label.XFAIL)
        print(
            "Bugfix validation inconclusive: the test runner did not "
            "finish; preserving ERROR rather than reporting a validation "
            "verdict."
        )
        return False

    has_failure = False
    for r in test_result.results:
        if r.status == Result.Status.OK and r.has_label(Result.Label.LOG_CHECK):
            # A clean health check is not a test that "failed to reproduce";
            # leave it untouched so it does not become a spurious failure.
            continue
        r.set_label(Result.Label.XFAIL)
        if r.status == Result.Status.FAIL:
            # A failing test, or a fatal / sanitizer assert / lost key on the
            # validated binary, both mean the bug was reproduced.
            r.status = Result.Status.OK
            has_failure = True
        elif r.status == Result.Status.OK:
            r.status = Result.Status.FAIL
    if not has_failure:
        # The bug did not reproduce on this arch - every regression test case
        # still passed on master HEAD here. Report SKIPPED so the per-arch job
        # exits 0 (`Result.is_ok` includes SKIPPED) and the GitHub status is
        # not red. The post-hook in `new_tests_check.py` uses `is_success`
        # (strict - `OK`/`XFAIL` only), so a SKIPPED per-arch job does NOT
        # count as a validation, preserving the contract that at least one
        # arch must reproduce the bug. The caller propagates this SKIPPED to
        # the top-level `R` (see `bugfix_validation_no_repro`).
        print("Bug does not reproduce on this arch - bugfix validation N/A")
        test_result.set_status(Result.Status.SKIPPED).set_info(
            "Bug does not reproduce on this arch - bugfix validation N/A"
        )
        return True
    test_result.set_success()
    return False


def attach_post_verdict_artifacts(
    test_result: Result, artifacts: list, preserve_verdict: bool
) -> None:
    """Attach artifact-collection rows without letting them decide the status.

    `extend_sub_results` re-derives the parent status from its children, so rows
    appended once the run is over overwrite whatever the parent said. With
    `preserve_verdict` the parent's own status wins instead, while the rows stay
    visible in the report: on a bugfix-validation job that status is the
    validation verdict, which `new_tests_check.py` reads with strict
    `is_success` to decide whether any arch validated the bug.

    The captured status is restored rather than forced to `OK`, so every verdict
    the inverter can set survives: reproduction `OK`, no-repro `SKIPPED`,
    inconclusive `ERROR`.
    """
    verdict = test_result.status
    test_result.extend_sub_results(artifacts)
    if preserve_verdict:
        test_result.set_status(verdict)


def reconcile_bugfix_crash_repro(result: Result, fatals: list) -> bool:
    """Fold a build type's fatal-log rows into its per-test result for bugfix
    validation, treating a master-HEAD server crash as a reproduction.

    A sanitizer assert / fatal in the master-HEAD server log (the
    `BLOCKER`-labelled rows of `check_fatal_messages_in_logs`) means the server
    crashed while running only the changed tests. With
    `-fno-sanitize-recover=all` a reproduced UBSan bug kills the server
    outright, which aborts the runner (`StopTesting`, exit code 2) and poisons
    the per-test rows with `ERROR` - so a crash-manifesting bugfix could never
    validate. That abort IS the bug reproducing, not an infra failure:
    downgrade the runner-level `ERROR` and the per-row `ERROR`s it caused to
    `FAIL`, which the inverter then flips into a successful reproduction. A run
    that ends in `ERROR` without a fatal in the server logs (genuine infra
    failure) is preserved as inconclusive (#105789). OOM kills are excluded:
    the dmesg OOM row carries no `BLOCKER` label.

    Capture the runner-level `ERROR` before `extend_sub_results`, which
    recomputes the aggregate status from child rows only and would otherwise
    erase a runner-level `ERROR` set by `FTResultsProcessor` (e.g.
    `not s.success_finish`) when the parsed rows are all `OK`/`FAIL`; restore
    it so `invert_bugfix_validation_status` still sees the error and does not
    flip a harness-level termination into green.

    Returns whether a crash reproduction was detected.
    """
    runner_level_error = result.is_error()
    crash_repro = any(
        r.status == Result.Status.FAIL and r.has_label(Result.Label.BLOCKER)
        for r in fatals
    )
    if crash_repro:
        print(
            "The master-HEAD server crashed with a sanitizer/fatal failure "
            "while running the changed tests - treating the resulting runner "
            "abort / per-test errors as the bug reproducing."
        )
        for r in result.results:
            if r.status == Result.Status.ERROR:
                r.status = Result.Status.FAIL
    result.extend_sub_results(fatals)
    if runner_level_error and not crash_repro:
        result.status = Result.Status.ERROR
    return crash_repro


def checkpoint_collected_results(
    job_name: str, collected_results: list, is_local_run: bool
):
    """Persist the results collected so far into the job's existing result file, so
    a job killed during the post-processing that follows still publishes them.

    Assigns NO status: every status decision in `main` runs after this point, so a
    status here would be published as the verdict on a killed job. Left `RUNNING`,
    the runner's `KILLED` patch decides it, and that patch keeps the children.

    Updates the existing result instead of building a fresh one, because
    `Result.create_from` takes no `ext` and would drop the `run_url`. Published by
    `dump_atomically` because `Result.dump` truncates in place, and `Result.from_fs`
    refuses to parse the truncation that a kill mid-write would leave.

    Skipped on a local run, which has no runner to publish anything.

    Best-effort, and never raises: the final `complete_job` writes these results
    again, so a failure here must not cost `main` everything that follows it.
    """
    if is_local_run:
        return
    try:
        result = Result.from_fs(job_name)
        result.results = list(collected_results)
        result.dump_atomically()
    except Exception as e:
        # No temp-file cleanup here: a cleanup that itself raises would defeat the
        # guard. A leftover is named `*.tmp`, never the published name.
        print(f"WARNING: Failed to checkpoint collected results: {e}")
        # Indented so no line starts at column zero: a column-zero
        # `Traceback (most recent call last):` in `job.log` is read as a runner failure.
        for line in traceback.format_exc().splitlines():
            print(f"  {line}")


def main():
    args = parse_args()
    test_options = [to.strip() for to in args.options.split(",")]
    batch_num, total_batches = 0, 0
    config_installs_args = ""
    is_flaky_check = False
    is_targeted_check = "targeted" in test_options
    is_bugfix_validation = False
    is_s3_storage = False
    is_azure_storage = False
    is_database_replicated = False
    is_shared_catalog = False
    is_encrypted_storage = random.choice([True, False])
    is_parallel_replicas = False
    is_plan_based_parallel_replicas = False
    is_llvm_coverage = False
    is_excluded_from_llvm = False
    is_per_test_coverage = False
    is_clock_offset = False
    runner_options = ""
    # optimal value for most of the jobs
    nproc = int(Utils.cpu_count() * 0.6)
    info = Info()

    for to in test_options:
        if "/" in to:
            batch_num, total_batches = map(int, to.split("/"))
        elif to in OPTIONS_TO_INSTALL_ARGUMENTS:
            pass
        elif to.startswith("amd_") or to.startswith("arm_"):
            pass
        elif to in OPTIONS_TO_TEST_RUNNER_ARGUMENTS:
            pass
        elif to == "per_test_coverage":
            pass
        elif to == "clock offset":
            pass
        else:
            assert False, f"Unknown option [{to}]"

        if to in OPTIONS_TO_INSTALL_ARGUMENTS:
            print(f"NOTE: Enabled config option [{OPTIONS_TO_INSTALL_ARGUMENTS[to]}]")
            config_installs_args += f" {OPTIONS_TO_INSTALL_ARGUMENTS[to]}"

        if to in OPTIONS_TO_TEST_RUNNER_ARGUMENTS:
            if to in ("parallel", "sequential") and (
                args.test or is_targeted_check
            ):
                # Explicit and selected test lists include both execution flavors.
                continue
            else:
                runner_options += f" {OPTIONS_TO_TEST_RUNNER_ARGUMENTS[to]}"
                print(
                    f"NOTE: Enabled test runner option [{OPTIONS_TO_TEST_RUNNER_ARGUMENTS[to]}]"
                )

        if "targeted" in to:
            is_targeted_check = True
        elif "flaky" in to:
            is_flaky_check = True
        elif "BugfixValidation" in to:
            is_bugfix_validation = True
        elif to.startswith("amd_") and "coverage" in to:
            is_llvm_coverage = True
        if "excluded_from_llvm" in to:
            is_excluded_from_llvm = True
        if "per_test_coverage" in to:
            is_per_test_coverage = True
        if to == "clock offset":
            is_clock_offset = True
        if "s3 storage" in to:
            is_s3_storage = True
        if "azure" in to:
            is_azure_storage = True
        if "DBReplicated" in to:
            is_database_replicated = True
        if "SharedCatalog" in to:
            is_shared_catalog = True
        if to == "ParallelReplicas":
            is_parallel_replicas = True
        if to == "plan-based":
            is_plan_based_parallel_replicas = True

    is_no_stateful = "--no-stateful" in runner_options

    # The xfail inversion (and therefore the "a crash on master HEAD is a
    # reproduction" reading of a server death) only applies when the PR is
    # labelled as a bugfix; an unlabelled run of this job executes the sanity
    # test instead, where a crash is an ordinary infra failure and must keep
    # its ERROR classification in `FTResultsProcessor`.
    is_labeled_bugfix_validation = is_bugfix_validation and (
        Labels.PR_BUGFIX in info.pr_labels
        or Labels.PR_CRITICAL_BUGFIX in info.pr_labels
    )

    # If this PR only touches test files (no production/config code changed),
    # this job only needs to run if one of the changed tests would even be
    # selected here - and, when the job is also hash-batched (N/M), only the
    # batch(es) containing a changed test need to run. Other jobs/batches
    # would produce results identical to master and can be skipped. Note:
    # "parallel"/"sequential" job flavors need no batch number of their own
    # (e.g. "amd_debug, parallel") - the flavor-applicability check below must
    # not be gated on batching being active.
    if (
        not is_flaky_check
        and not is_targeted_check
        and not is_bugfix_validation
        and not is_llvm_coverage
        and not is_excluded_from_llvm
        and not is_per_test_coverage
        and not args.test
    ):
        changed_files = info.get_changed_files()
        # The `arm_release` jobs replacing the LLVM coverage jobs in pull requests must run in full
        # when a CI job script changes: `filter_job.py` lets them through for that very reason.
        # The plan-based parallel replicas jobs too: a change to the job script can break how they
        # install and start the server with the plan-based profile. The clock offset jobs too: a change
        # to the job script can break how they choose the offset and run with the shifted clocks.
        is_coverage_replacement_with_ci_script_changes = False
        if info.pr_number > 0 and any(
            Targeting.is_ci_job_script(f) for f in changed_files or []
        ):
            # Not at module scope: `ci.defs.job_configs` needs a bare `praktika` on `sys.path`.
            from ci.defs.job_configs import JobConfigs

            is_coverage_replacement_with_ci_script_changes = info.job_name in [
                j.name
                for j in JobConfigs.functional_tests_arm_release_coverage_replacement_pr_jobs
                + JobConfigs.functional_tests_arm_release_plan_based_parallel_replicas_jobs
                + JobConfigs.functional_tests_arm_release_clock_offset_jobs
            ]
        if changed_files:
            # A changed test data submodule is owned by the tests that read it:
            # treat it as a change of their source files, so that a bump of the
            # submodule runs only the batches containing these tests.
            changed_files = [
                expanded
                for f in changed_files
                for expanded in (
                    Targeting.test_files_using_test_data_submodule(f)
                    if Targeting.is_test_data_submodule(f)
                    else [f]
                )
            ]
        if (
            changed_files
            and not is_coverage_replacement_with_ci_script_changes
            and all(
                Targeting.is_functional_test_file(f)
                or Targeting.is_integration_test_file(f)
                or Targeting.is_ci_job_script(f)
                or Targeting.is_documentation_file(f)
                for f in changed_files
            )
        ):
            changed_functional_files = [
                f for f in changed_files if Targeting.is_functional_test_file(f)
            ]
            if not changed_functional_files:
                Result.create_from(
                    status=Result.Status.SKIPPED,
                    info="Only non-functional test files changed in this PR - nothing for this job to run",
                ).complete_job()
            # "parallel"/"sequential" is a second, independent sharding dimension:
            # each is hash-batched separately (--no-sequential/--no-parallel), and
            # a test tagged no-parallel/sequential never runs under the "parallel"
            # flavor (and vice versa) regardless of batch. Restrict to the changed
            # tests that this job flavor would even select before checking batches.
            is_parallel_flavor = "parallel" in test_options
            is_sequential_flavor = "sequential" in test_options
            hash_batch_files = []
            for f in changed_functional_files:
                hash_batch_file = Targeting.functional_test_hash_batch_file(f)
                if hash_batch_file is None:
                    # Could not resolve to a concrete test source file (e.g. an
                    # orphan data file) - be conservative and run the batch normally.
                    hash_batch_files = None
                    break
                is_sequential_test = Targeting.is_sequential_functional_test(
                    hash_batch_file
                )
                if is_parallel_flavor and is_sequential_test:
                    continue
                if is_sequential_flavor and not is_sequential_test:
                    continue
                hash_batch_files.append(hash_batch_file)
            if hash_batch_files is not None and not hash_batch_files:
                Result.create_from(
                    status=Result.Status.SKIPPED,
                    info="Only test files changed in this PR and none of the changed tests apply to this job's parallel/sequential flavor",
                ).complete_job()
            if (
                hash_batch_files is not None
                and batch_num
                and total_batches > 1
                and not any(
                    zlib.crc32(f.encode("utf-8")) % total_batches == batch_num - 1
                    for f in hash_batch_files
                )
            ):
                Result.create_from(
                    status=Result.Status.SKIPPED,
                    info="Only test files changed in this PR and none of the changed tests fall into this batch",
                ).complete_job()

    if is_llvm_coverage:
        # Pin random-by-default fault injection seeds server-side (in the default
        # profile) so coverage is deterministic, instead of injecting them as
        # per-query client settings (which broke tests that switch to readonly
        # mode mid-session). See tests/config/users.d/coverage_fault_injection_seeds.xml.
        config_installs_args += " --llvm-coverage"

    # The automatic profile replaces the plain one rather than joining it: both set
    # `enable_parallel_replicas`, `max_parallel_replicas`, `cluster_for_parallel_replicas` and
    # `parallel_replicas_for_non_replicated_merge_tree`, so installing both would leave the values to
    # whichever file `users.d` happens to load second.
    # The plan-based job keeps its own profile: it covers the plan-based implementation, and its blacklist would
    # only tolerate failures with `--autopr`.
    # The flaky check keeps the plain profile for every commit. The tests that are unstable with parallel replicas
    # fail with the plain profile: the automatic mode leaves most queries of a test on one replica. A check that
    # took the automatic mode for every second commit would pass such a test or not depending on the commit hash.
    autopr_mode_note = ""
    if (
        is_parallel_replicas
        and not is_plan_based_parallel_replicas
        and not is_flaky_check
        and parallel_replicas_job_runs_autopr(info.sha)
    ):
        config_installs_args = config_installs_args.replace(OPTIONS_TO_INSTALL_ARGUMENTS["ParallelReplicas"], AUTOPR_ARGUMENT)
        runner_options += f" {AUTOPR_ARGUMENT}"
        # The loop above has already announced the plain option as enabled; say that it is gone.
        print(
            f"NOTE: Replaced config option [{OPTIONS_TO_INSTALL_ARGUMENTS['ParallelReplicas']}] with [{AUTOPR_ARGUMENT}]"
        )
        autopr_mode_note = "Ran with automatic parallel replicas (automatic_parallel_replicas_mode = 1)."
        print(f"NOTE: {autopr_mode_note}")

    clock_offset_note = ""
    if is_clock_offset:
        clock_offset = choose_clock_offset()
        os.environ[CLOCK_OFFSET_ENV] = str(clock_offset)
        # SeaweedFS uses the real clock and rejects the requests signed decades ahead with `RequestTimeTooSkewed`,
        # so it runs without authentication here (see `setup_seaweedfs.sh`).
        os.environ["SEAWEEDFS_DISABLE_AUTH"] = "1"
        shifted_time = datetime.datetime.fromtimestamp(time.time() + clock_offset, tz=datetime.timezone.utc)
        clock_offset_note = (
            f"Ran with the clocks shifted to {shifted_time:%Y-%m-%d %H:%M:%S} UTC ({CLOCK_OFFSET_ENV}={clock_offset})."
        )
        print(f"NOTE: {clock_offset_note}")

    if is_shared_catalog or is_parallel_replicas:
        pass
    else:
        if allow_oversubscription(args.options, test_options, is_flaky_check, is_targeted_check):
            # Plain binary job runs fast; allow higher concurrency
            nproc = int(Utils.cpu_count() * 1.2)
        elif is_database_replicated:
            nproc = int(Utils.cpu_count() * 0.4)
        elif "msan" in args.options:
            # MSan is slow
            nproc = int(Utils.cpu_count() * 0.4)
        elif is_azure_storage:
            # azure FT runs only under ASan; concurrent heavy queries overrun the
            # shared server memory cap, so the OvercommitTracker kills queries across
            # all co-scheduled tests. Lower concurrency to keep peak total RSS under it.
            nproc = int(Utils.cpu_count() * 0.4)
        elif is_per_test_coverage:
            cidb_cluster = CIDBCluster()
            if not info.is_local_run:
                assert cidb_cluster.is_ready()
            nproc = 1
        else:
            pass

    workers = None
    if args.workers:
        print(f"Workers count set from --workers: {args.workers}")
        workers = args.workers
    elif is_flaky_check:
        workers = max(1, nproc - 1)
        print(f"Workers count set to nproc-1 for flaky check: {workers}")
    else:
        workers = max(1, nproc)
        print(f"Workers count set to optimal value: {workers}")

    runner_options += f" --jobs {workers}"

    if is_targeted_check and info.is_merge_queue_event:
        # The merge queue is meant to fail fast: a few failures are enough to bounce
        # the entry, and running the rest of the selection only delays the queue.
        runner_options += " --max-failures 3"
    elif is_flaky_check or is_targeted_check:
        # Stop after 5 total failures across all parallel workers (fast feedback on broken PRs).
        runner_options += " --max-failures 5"

    if is_excluded_from_llvm:
        # Run only tests that are normally disabled under LLVM coverage
        runner_options += " --excluded-from-llvm"
    elif is_llvm_coverage:
        # Randomization makes coverage non-deterministic, long tests are slow to collect coverage
        runner_options += " --llvm-coverage"
        # %c enables continuous mode: counters are memory-mapped into the file,
        # so the profile is valid at every instant instead of being written only
        # by an interruptible exit-time dump (see integration_test_job.py).
        # It also releases the static counter section to the OS, and per-test coverage reads
        # that section in the server process, so the two modes are mutually exclusive.
        if is_per_test_coverage:
            # No .profraw of the per-test job is merged, so it writes none.
            os.environ["LLVM_PROFILE_FILE"] = os.devnull
            runner_options += " --collect-per-test-coverage"
        else:
            os.environ["LLVM_PROFILE_FILE"] = f"ft-{batch_num}-%c%2m.profraw"
            runner_options += " --no-random-settings --no-random-merge-tree-settings  --no-long"

    diagnostics_dir = f"{temp_dir}/random-settings-diagnostics"
    runner_options += f" --random-settings-diagnostics-dir {diagnostics_dir}"

    # `--repeat-newly-modified-tests` ranks the tests it is given by name and
    # repeats the highest-numbered ones, which identifies the newly added tests
    # only when the runner is given the whole suite. Targeted checks already
    # repeat the entire related test list.
    if (
        not is_flaky_check
        and not is_targeted_check
        and not is_llvm_coverage
        and not is_bugfix_validation
        and not args.test
        and "--no-random-settings" not in runner_options
    ):
        runner_options += " --repeat-newly-modified-tests"

    # The tests a PR adds must drop the tables they create. Only a PR stores the key, so
    # master and the merge queue do not check. Bugfix validation inverts the results, so a
    # failure for leftover tables there would read as a reproduced bug.
    new_test_files = info.get_kv_data("new_stateless_test_files")
    if new_test_files and not is_bugfix_validation:
        new_tests_file = f"{temp_dir}/new_tests.txt"
        Path(new_tests_file).write_text(
            "".join(f"{Path(path).name}\n" for path in new_test_files), encoding="utf-8"
        )
        runner_options += f' --new-tests-file "{new_tests_file}"'

    rerun_count = 1
    if args.count:
        print(f"Rerun count set from --count: {args.count}")
        rerun_count = args.count
    elif is_flaky_check:
        # Large repeat count so the 45-min global_time_limit is the effective stopping
        # condition, not the repeat count.  Tests run in parallel (--jobs N) with fresh
        # random settings per TestCase; --max-failures 5 stops early on broken PRs.
        rerun_count = 50
    elif is_targeted_check and info.is_merge_queue_event:
        # The merge-queue targeted check reruns the PR's coverage selection
        # against the merged `master` state to catch a PR breaking a test it
        # touches or covers. The PR CI already repeated the selection 50 times,
        # so a few repetitions here still sample the randomized settings, and the
        # run usually ends well before its time limit instead of filling it.
        rerun_count = 3
    elif is_targeted_check:
        rerun_count = 50

    if is_targeted_check:
        runner_options += " --long-test-runs-ratio 1"

    if is_flaky_check or is_targeted_check:
        # Targeted checks repeat sequential tests as often as parallel tests;
        # flaky checks retain their reduced sequential repetition budget.
        runner_options += f" --sequential-test-runs {rerun_count if is_targeted_check else rerun_count // 2}"

    if (is_azure_storage or is_s3_storage) and is_encrypted_storage:
        config_installs_args += " --encrypted-storage"
        runner_options += " --encrypted-storage"

    if is_bugfix_validation:
        os.environ["GLOBAL_TAGS"] = "no-random-settings"
        ch_path = temp_dir
        # Download the master-HEAD binaries matching this job's runner arch:
        # the aarch64 job runs on an ARM runner and must use the ARM builds.
        build_types = bugfix_build_types(info.job_name)
        bt_paths = {bt: f"{temp_dir}/clickhouse_{bt}" for bt in build_types}
        # In local runs, only reuse existing binaries; probing master commits in S3
        # depends on `master_commits` workflow data populated by CI workflow hooks
        # and is not available locally.
        if info.is_local_run:
            missing = [str(p) for p in bt_paths.values() if not Path(p).is_file()]
            assert not missing, (
                "Local bugfix validation requires all build-type binaries to be "
                f"present under {temp_dir}; missing: {missing}"
            )
            build_urls = None
        else:
            build_urls = find_master_builds(build_types)
            assert build_urls, "Could not find master builds in S3"
        if build_urls:
            download_master_builds(build_urls, bt_paths, info.is_local_run)
        Shell.run(
            f"cp {temp_dir}/clickhouse_{build_types[0]} {temp_dir}/clickhouse",
            verbose=True,
            strict=True,
        )
    elif args.path:
        assert Path(args.path).is_dir(), f"Path [{args.path}] is not a directory"
        ch_path = str(Path(args.path).absolute())
    else:
        paths_to_check = [
            f"{temp_dir}/clickhouse",  # it's set for CI runs, but we need to check it
            f"{Utils.cwd()}/build/programs/clickhouse",
            f"{Utils.cwd()}/clickhouse",
        ]
        for path in paths_to_check:
            if Path(path).is_file():
                ch_path = str(Path(path).parent.absolute())
                break
        else:
            raise FileNotFoundError(
                "ClickHouse binary not found in any of the paths: "
                + ", ".join(paths_to_check)
                + ". You can also specify path to binary via --path argument"
            )

    Shell.check(f"chmod +x {ch_path}/clickhouse")

    stop_watch = Utils.Stopwatch()

    res = True
    results = []
    debug_files = []

    stages = list(JobStages)
    if not is_per_test_coverage:
        stages.remove(JobStages.COLLECT_COVERAGE)
    else:
        stages.remove(JobStages.COLLECT_LOGS)
    if is_per_test_coverage or info.is_local_run or is_bugfix_validation:
        # For bugfix validation, fatal message checking is done per-build-type
        # inside the bugfix validation loop below, so skip the outer stage.
        stages.remove(JobStages.CHECK_ERRORS)
    if info.is_local_run:
        if JobStages.COLLECT_LOGS in stages:
            stages.remove(JobStages.COLLECT_LOGS)
        if JobStages.COLLECT_COVERAGE in stages:
            stages.remove(JobStages.COLLECT_COVERAGE)
    # The merge queue skips the diagnostics too: they rerun every failed test for up to
    # two minutes before the job reports, and the culprit removal of the queue starts
    # only when the job ends, so every broken entry would stay in the queue longer. The
    # queue does not use the diagnosis, and the PR CI of the entry keeps it.
    if (
        is_flaky_check
        or is_per_test_coverage
        or is_bugfix_validation
        or is_targeted_check
        or info.is_local_run
        or info.is_merge_queue_event
    ):
        stages.remove(JobStages.DIAGNOSTICS)

    tests = args.test

    # for local run check if stateful tests are present to skip prepare_stateful_data and start faster if not
    has_stateful_tests = True
    if tests and info.is_local_run:
        from glob import glob

        has_stateful = False
        for test_pattern in tests:
            test_pattern_clean = test_pattern.strip()
            matching_files = glob(
                f"tests/queries/**/*{test_pattern_clean}*.sql", recursive=True
            )
            matching_files += glob(
                f"tests/queries/**/*{test_pattern_clean}*.sh", recursive=True
            )
            for test_file in matching_files:
                try:
                    with open(test_file, "r", encoding="utf-8", errors="ignore") as f:
                        content = f.read()
                        if "stateful" in content.lower():
                            has_stateful = True
                            break
                except Exception:
                    pass
            if has_stateful:
                break
        if not has_stateful:
            has_stateful_tests = False

    targeter = Targeting(info=info)
    if is_flaky_check or is_bugfix_validation:
        if info.is_local_run:
            assert (
                args.test
            ), "For running flaky or bugfix_validation check locally, test case name must be provided via --test"
        else:
            if is_bugfix_validation and not is_labeled_bugfix_validation:
                # Not a bugfix PR - run a simple sanity test
                tests = ["00001_select_1"]
            elif is_flaky_check:
                # Flaky check runs only changed/new test files in this PR.
                # Previously failed and coverage-relevant tests are handled
                # by the separate targeted check jobs.
                tests = targeter.get_changed_tests()
                tests_str = ", ".join(tests) if tests else "(none)"
                print(f"[flaky-check] Changed/new tests ({len(tests)}): {tests_str}")
            else:
                tests = targeter.get_changed_tests()

        if tests:
            print(f"Test list: [{tests}]")
        else:
            # early exit
            Result.create_from(
                status=Result.Status.SKIPPED, info="No tests to run"
            ).complete_job()

    if is_targeted_check:
        assert not args.test, "--test cannot override the test selection"
        try:
            # The CIDB-backed selection runs host-side in the targeted-selection
            # pre-hook (`job_hooks/select_tests_hook.py`), where the CIDB secret
            # is reachable; this job only loads its result. The loader fails the
            # job when the pre-hook left no manifest. The pre-hook also runs the
            # selector self-test (`test_selection_smoke`) before its live queries,
            # so there is no in-container smoke check here.
            tests, selection_result = targeter.load_prehook_selection()
            SELECTION_MANIFEST.parent.mkdir(parents=True, exist_ok=True)
            SELECTION_MANIFEST.write_text(
                json.dumps(
                    selection_manifest(targeter.selection_diagnostics, info), indent=2
                )
                + "\n"
            )
            selection_result.files = [str(SELECTION_MANIFEST)]
            results.append(selection_result)
        except (CIDBTimeoutError, GitHubUnavailableError) as ex:
            # CIDB is overloaded (typically while the coverage export inserts),
            # or the GitHub API keeps failing - only the *coverage* selection
            # needs them. The PR's changed/new tests do not: they come from the
            # changed-file list the Config Workflow already stored. Still run
            # those, so a merge-queue entry never goes green without rerunning its
            # changed tests against the merged state; only the coverage candidates
            # are lost. Skip (not fail) only when there are no changed tests to
            # fall back to - an ERROR would skip every job waiting on the core
            # blocking jobs. Not cached, so a rerun or the next commit selects again.
            if isinstance(ex, CIDBTimeoutError):
                cause = "test selection timed out in CIDB"
                comment = "CIDB timeout in test selection, rerun to test"
            else:
                cause = "the GitHub API failed during test selection"
                comment = "GitHub API error in test selection, rerun to test"
            changed_files = info.get_changed_files()
            tests = (
                Targeting.tests_from_changed_files(changed_files)
                if changed_files is not None
                else None
            )
            if tests is not None and info.is_merge_queue_event:
                master_tests = info.get_kv_data()["merge_queue_master_tests"]
                if master_tests["lookback_bound"]:
                    # The stored tests are only those changed inside the lookback
                    # window; the ones changed between the PR CI and the window are
                    # safe only if the coverage exports reach the window, which
                    # cannot be checked without CIDB. Fail rather than pass without
                    # them (a skip would pass too). Not cached, so a rerun selects again.
                    Result.create_from(
                        status=Result.Status.ERROR,
                        info=(
                            f"Coverage test selection unavailable ({cause}: {ex}), and "
                            "the tests changed on master since the PR CI cannot be "
                            "bounded without it (see "
                            "`Targeting.get_master_uncovered_tests_with_info`)\n"
                            f"{traceback.format_exc()}"
                        ),
                        results=results,
                    ).complete_job(do_not_cache=True)
                # Without CIDB the selection cannot tell which of the tests changed on
                # `master` since the PR CI coverage already knows, so run all of them
                # rather than none (see `Targeting.get_merge_queue_master_tests`).
                tests = sorted(set(tests) | set(master_tests["tests"]))
            message = (
                f"Coverage test selection unavailable ({cause}: {ex}); "
                f"running only the {len(tests) if tests else 0} changed/new tests"
                f"{' and tests changed on master' if info.is_merge_queue_event else ''}."
            )
            print(f"WARNING: {message}")
            info.add_workflow_warning(message)
            if not tests:
                skipped = Result.create_from(
                    status=Result.Status.SKIPPED,
                    info=f"{message}\n{traceback.format_exc()}",
                    results=results,
                )
                skipped.set_comment(comment)
                skipped.complete_job(do_not_cache=True)
            else:
                results.append(
                    Result(
                        name="Fetch relevant tests",
                        status=Result.Status.OK,
                        info=message,
                    )
                )
        except Exception as ex:
            Result.create_from(
                status=Result.Status.ERROR,
                info=f"Failed to load test selection: {ex}\n{traceback.format_exc()}",
            ).complete_job()
        if not tests:
            Result.create_from(
                status=Result.Status.SKIPPED,
                info="No selected tests to run",
                results=results,
            ).complete_job()

    # A selection made by `Targeting` names whole tests, so it becomes an exact
    # selector. A hand-written `--test` stays the free-form regex it was typed as.
    if tests and not args.test:
        tests = [Targeting.selection_pattern(test) for test in tests]

    stage = args.param or JobStages.INSTALL_CLICKHOUSE
    if stage:
        assert stage in JobStages, f"--param must be one of [{list(JobStages)}]"
        print(f"Job will start from stage [{stage}]")
        while stage in stages:
            stages.pop(0)
        stages.insert(0, stage)

    Utils.add_to_PATH(f"{ch_path}:tests")
    CH = ClickHouseProc(
        is_db_replicated=is_database_replicated,
        is_shared_catalog=is_shared_catalog,
        is_per_test_coverage=is_per_test_coverage,
        is_llvm_coverage=is_llvm_coverage,
    )
    # `run_tests` runs `clickhouse-test` without changing directory, so clients
    # it spawns inherit the repository root and dump their cores there.
    # Declaring it lets `prepare_logs` retain the core of a client that died on a
    # fatal signal; without it such a crash leaves no core and no stack anywhere.
    CH.client_core_path = Utils.cwd()

    job_info = ""

    if res and JobStages.INSTALL_CLICKHOUSE in stages:

        def configure_log_export():
            if not info.is_local_run:
                print("prepare log export config")
                return CH.create_log_export_config()
            else:
                print("skip log export config for local run")

        def job_may_run_test_file(test_file):
            # Whether this job can select the stateless test `test_file` (the file name with
            # extension): the same filters as `clickhouse-test` applies to the test list.
            if tests and not any(re.search(t, test_file) for t in tests):
                return False
            is_sequential_test = Targeting.is_sequential_functional_test(test_file)
            # Compare whole options: `--no-parallel` is a prefix of `--no-parallel-replicas`.
            runner_option_list = runner_options.split()
            if "--no-sequential" in runner_option_list and is_sequential_test:
                return False
            if "--no-parallel" in runner_option_list and not is_sequential_test:
                return False
            if (
                batch_num
                and total_batches
                and not is_flaky_check
                and not is_targeted_check
                and zlib.crc32(test_file.encode("utf-8")) % total_batches
                != batch_num - 1
            ):
                return False
            return True

        def checkout_test_data_submodules():
            # Check out a test data submodule only if this job can run a test reading it,
            # so that the other jobs do not depend on fetching it. The job runs as `root`
            # in docker on a checkout owned by another user, hence `safe.directory`.
            submodules = [
                submodule
                for submodule in Targeting.TEST_DATA_SUBMODULES
                if any(
                    job_may_run_test_file(Path(f).name)
                    for f in Targeting.test_files_using_test_data_submodule(submodule)
                )
            ]
            if not submodules:
                print("No test of this job reads test data submodules")
                return True
            return Shell.check(
                "git -c safe.directory='*' submodule update --init --depth 1 --single-branch -- "
                + " ".join(submodules),
                retries=3,
                verbose=True,
            )

        # Randomize the mark and uncompressed cache policy (cache_policy.xml) across LRU, SLRU
        # and SIEVE to exercise all eviction policies. SIEVE is only implemented for the
        # CacheBase-backed caches, so it is not applied to the filesystem cache (storage_conf,
        # backed by FileCachePolicy). During bugfix validation the install configs are used with
        # downloaded master-side binaries that do not have the SIEVE branch in CacheBase, so SIEVE
        # is excluded there to avoid a server start-up failure.
        cache_policies = ["LRU", "SLRU"] if is_bugfix_validation else ["LRU", "SLRU", "SIEVE"]
        cache_policy = random.choice(cache_policies)
        print(f"Using mark/uncompressed cache policy: {cache_policy}")

        commands = [
            checkout_test_data_submodules,
            "rm -rf /etc/clickhouse-client/* /etc/clickhouse-server/* /etc/clickhouse-server1/* /etc/clickhouse-server2/*",
            # google *.proto files
            "mkdir -p /usr/share/clickhouse/ && ln -sf /usr/local/include /usr/share/clickhouse/protos",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-server",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-client",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-compressor",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-local",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-disks",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-obfuscator",
            f"ln -sf {ch_path}/clickhouse {ch_path}/clickhouse-format",
            f"ln -sf {ch_path}/clickhouse {ch_path}/ch",
            f"ln -sf /usr/bin/clickhouse-odbc-bridge {ch_path}/clickhouse-odbc-bridge",
            "cp programs/server/config.xml programs/server/users.xml /etc/clickhouse-server/",
            f"./tests/config/install.sh /etc/clickhouse-server /etc/clickhouse-client {config_installs_args}",
            "clickhouse-server --version",
            f"sed -i 's|>/test/chroot|>{temp_dir}/chroot|' /etc/clickhouse-server**/config.d/*.xml",
            CH.set_random_timezone,
        ]

        # The mark and uncompressed caches default to SLRU (in cache_policy.xml).
        # Patch the replica config directories (/etc/clickhouse-server1, /etc/clickhouse-server2)
        # too: install.sh has already copied the configs for DBReplicated jobs by this point.
        if cache_policy != "SLRU":
            commands.append(
                f"sed -i -e 's|<mark_cache_policy>SLRU</mark_cache_policy>|<mark_cache_policy>{cache_policy}</mark_cache_policy>|' "
                f"-e 's|<uncompressed_cache_policy>SLRU</uncompressed_cache_policy>|<uncompressed_cache_policy>{cache_policy}</uncompressed_cache_policy>|' "
                f"/etc/clickhouse-server*/config.d/cache_policy.xml"
            )

        # Sanitizer builds run under heavy memory pressure: besides the server's
        # own ASan overhead, the parallel runner keeps dozens of ASan-instrumented
        # `clickhouse-client` processes alive at once (~0.4 GiB each, ~17 GiB in
        # total on a 60 GiB host). With the default 0.9
        # `max_server_memory_usage_to_ram_ratio` the server is allowed to grow to
        # ~0.9 of RAM on its own, so it can drive the host into a global OOM and be
        # killed at an RSS well below its own memory limit - before any query hits
        # `MEMORY_LIMIT_EXCEEDED` - which surfaces as a "Server died" failure.
        # Cap the server low enough that the clients' footprint still fits, so the
        # server kills a runaway query gracefully instead of being OOM-killed by
        # the host. This applies to every sanitizer run, not just the flaky check
        # (which previously used 0.8, sufficient there only because it runs a small
        # test subset at reduced concurrency). 0.7 stays comfortably above the
        # largest legitimate single-query need (the ~25 GiB stateful-load INSERT).
        # The heaviest configs also cut test concurrency (see the `nproc` block
        # above, e.g. azure) so that the *aggregate* RSS of concurrent queries
        # stays under this cap too; the memory-heavy distributed-plan parallel
        # job instead runs on a larger 128 GiB runner (see `job_configs.py`),
        # where the cap sits well above its aggregate RSS at full concurrency.
        #
        # The cap must follow the binary actually being launched, not the job
        # option string: bugfix validation passes only `BugfixValidation` in
        # `--options` yet starts with the `build_types[0]` master-HEAD binary
        # (always `*_asan_ubsan`), and its validation loop later swaps to the
        # other build types, re-deriving the cap on every swap (sanitizer ->
        # 0.7, debug -> server default; see the TEST stage below).
        memory_cap_source = build_types[0] if is_bugfix_validation else args.options
        if any(san in memory_cap_source for san in SANITIZERS):
            commands.append(lambda: CH.set_memory_ratio(0.7))

        if is_flaky_check:
            commands.append(CH.enable_thread_fuzzer_config)

        os.environ["MALLOC_CONF"] = (
            f"prof_prefix:{temp_dir}/jemalloc_profiles/clickhouse.jemalloc"
        )

        # With shifted clocks, the TLS certificate of the CI Logs cluster looks expired, and the exported times
        # would be wrong anyway.
        # Bugfix validation runs with downloaded master-side binaries and has no
        # CI Logs credentials provisioned for it, so configuring the export would
        # only emit a "Failed to configure log export" workflow warning. Its system
        # logs are not exported, so skip the setup entirely.
        if not is_llvm_coverage and not is_clock_offset and not is_bugfix_validation:
            commands.append(configure_log_export)

        results.append(
            Result.from_commands_run(name="Install ClickHouse", command=commands)
        )
        res = results[-1].is_ok()

    assert (
        Path(ch_path + "/clickhouse").is_file()
        or Path(ch_path + "/clickhouse").is_symlink()
    ), f"clickhouse binary not found under [{ch_path}]"

    if res and JobStages.START in stages:
        step_name = "Start ClickHouse Server"
        print(step_name)

        # Reasons recorded by the setup closure that must reach the persisted
        # Result.info (CIDB test_context_raw) even when setup ultimately
        # succeeds - e.g. a non-fatal seaweedfs log-table/restart failure that would
        # otherwise be invisible in CIDB (only visible as a report-page warning).
        setup_notes = []

        def start():
            # `from_commands_run` captures this closure's stdout into the step
            # Result.info (hence CIDB test_context_raw) only when it returns a
            # failing value. Print a concise "SETUP FAILURE: <sub-step>" marker
            # at each failure point so the opaque "Start ClickHouse Server"
            # umbrella can be split into measurable sub-causes (seaweedfs /
            # wait_ready / kafka / stateful) instead of one bucket.
            if not (CH.start_seaweedfs(test_type="stateless") and CH.start_azurite()):
                print("SETUP FAILURE: seaweedfs/azurite did not start")
                return False
            # Only the initial setup boot is retried; the per-build-type
            # binary-swap boot below stays fail-closed.
            boot_attempts = 3
            booted = False
            for boot_attempt in range(boot_attempts):
                if not CH.start():
                    setup_failure = "clickhouse-server process did not start"
                elif not CH.wait_ready():
                    # wait_ready() already tails the server err log to stdout on
                    # timeout; the marker just names the sub-step for triage.
                    setup_failure = "clickhouse-server not ready (wait_ready)"
                else:
                    booted = True
                    break
                # Only a boot no tracked replica survived is retried. While one is
                # still up, the next attempt would wipe the run directory it is
                # using, so this fails with `wait_ready`'s diagnostics instead.
                if any(
                    p is not None and p.poll() is None
                    for p in (CH.proc, CH.proc_1, CH.proc_2)
                ):
                    break
                if boot_attempt + 1 < boot_attempts:
                    print(
                        f"SETUP WARNING: {setup_failure} "
                        f"(attempt {boot_attempt + 1}/{boot_attempts}); restarting"
                    )
                    CH.stop_server()
                    CH.clean_logs()
                    Utils.sleep(5)
            if not booted:
                print(f"SETUP FAILURE: {setup_failure}")
                return False

            if not CH.start_kafka():
                info.add_workflow_warning("Failed to start Kafka")
                print("SETUP FAILURE: kafka did not start")
                # Fail fast on infra setup errors so we don't burn time
                # triaging Kafka/Avro test failures caused by a broken setup.
                return False

            # Skipped for bugfix validation and clock offset runs, which never configured
            # the export (see the INSTALL stage); there is nothing to start.
            if not Info().is_local_run and not is_clock_offset and not is_bugfix_validation:
                if not CH.start_log_exports(stop_watch.start_time):
                    info.add_workflow_warning("Failed to start log export")
                    print("Failed to start log export")

            res = True
            if has_stateful_tests:
                if not CH.prepare_stateful_data(
                    with_s3_storage=is_s3_storage,
                    is_db_replicated=is_database_replicated,
                    no_stateful=is_no_stateful,
                    # `args.options` (e.g. "amd_asan_ubsan, distributed plan, parallel")
                    # already carries the sanitizer name in the same format
                    # `prepare_stateful_data`'s `is_sanitizer` check expects, so the
                    # normal (non-bugfix-validation) path can reuse it directly - it
                    # must not stay `None` here, since every sanitizer stateless run
                    # now sets the tighter 0.7 memory ratio (see below) and needs the
                    # reduced `MAX_INSERT_THREADS` to fit under it.
                    build_type=(
                        build_types[0] if is_bugfix_validation else args.options
                    ),
                    step_timeout=stateful_prep_step_timeout(info),
                    # Of the lanes this job runs, only the flaky check arms
                    # `ThreadFuzzer`, and the stateful fixture load is setup, not a
                    # test: no assertion depends on how its statements interleave.
                    stop_thread_fuzzer=is_flaky_check,
                ):
                    print(
                        "SETUP FAILURE: "
                        + (
                            CH.stateful_setup_error
                            or "prepare_stateful_data failed"
                        )
                    )
                    res = False
                elif not CH.insert_system_zookeeper_config():
                    print("SETUP FAILURE: insert_system_zookeeper_config failed")
                    res = False
            if res:
                print("stateful data prepared")
            return res

        results.append(
            Result.from_commands_run(
                name=step_name,
                command=start,
            )
        )
        # Surface non-fatal setup notes (e.g. seaweedfs) into the persisted Result
        # so they are queryable in CIDB test_context_raw even on the success path.
        for note in setup_notes:
            results[-1].set_info(note)
        res = results[-1].is_ok()

    # `clickhouse-test` appends and `git clean -ffd` keeps these gitignored
    # paths. Outside the `res` guard below: a setup failure skips the tests but
    # still reaches the attach, uploading a previous job's dump as this run's.
    if JobStages.TEST in stages:
        for stale in collect_stacktrace_logs(Utils.cwd()):
            Path(stale).unlink()

    test_result = None
    test_run_completed = False
    if res and JobStages.TEST in stages:
        stop_watch_ = Utils.Stopwatch()
        step_name = "Tests"
        print(step_name)

        ft_res_processor = FTResultsProcessor(wd=temp_dir)

        global_time_limit = 0
        if is_flaky_check:
            FLAKY_CHECK_TIME_LIMIT = 45 * 60
            # Floor the budget at a small positive value: `run_tests` interprets
            # `global_time_limit == 0` as "pass no `--global_time_limit`", i.e. no
            # cap at all. If setup already consumed the whole budget (more likely
            # under the tighter merge-queue limit) a `0` here would turn the run
            # unbounded, defeating the very latency bound it is meant to enforce.
            # A minimal explicit limit keeps the run bounded while still doing one
            # quick pass. Mirrors the targeted-check floor below.
            global_time_limit = max(
                FLAKY_CHECK_TIME_LIMIT - int(stop_watch.duration), 60
            )
            print(
                f"Flaky-check time limit: {FLAKY_CHECK_TIME_LIMIT}s"
                f" (elapsed so far: {int(stop_watch.duration)}s,"
                f" remaining: {global_time_limit}s)"
            )

            runner_exit_code = run_tests(
                batch_num=0,
                batch_total=0,
                tests=list(tests) if tests else tests,
                extra_args=runner_options,
                random_order=True,
                rerun_count=rerun_count,
                global_time_limit=global_time_limit,
            )

        elif is_targeted_check:
            # The merge-queue run gets the same budget as the PR run: its reduced
            # rerun_count usually ends the run earlier anyway (the merge-queue
            # integration targeted check has a tighter one, see
            # `MERGE_QUEUE_TARGETED_CHECK_TIME_LIMIT`). Reaching the limit is not a failure
            # (see `GLOBAL_TIME_LIMIT_EXIT_CODE` in `FTResultsProcessor`).
            TARGETED_CHECK_TIME_LIMIT = 30 * 60
            global_time_limit = max(
                TARGETED_CHECK_TIME_LIMIT - int(stop_watch.duration), 60
            )
            print(
                f"Targeted-check time limit: {TARGETED_CHECK_TIME_LIMIT}s"
                f" (elapsed so far: {int(stop_watch.duration)}s,"
                f" remaining: {global_time_limit}s)"
            )

            runner_exit_code = run_tests(
                batch_num=0,
                batch_total=0,
                tests=list(tests) if tests else tests,
                extra_args=runner_options,
                random_order=True,
                rerun_count=rerun_count,
                global_time_limit=global_time_limit,
            )

        else:
            runner_exit_code = run_tests(
                batch_num=batch_num,
                batch_total=total_batches,
                tests=list(tests) if tests else tests,
                extra_args=runner_options,
                random_order=is_bugfix_validation,
                rerun_count=rerun_count,
                global_time_limit=global_time_limit,
                build_type=build_types[0] if is_bugfix_validation else None,
            )

        # These checks run an explicit list of tests, and `clickhouse-test` can
        # filter all of them out (e.g. every selected test is tagged `no-tsan` in
        # a TSan job) - that is a skip, not a failure.
        test_result = ft_res_processor.run(
            runner_exit_code=runner_exit_code,
            is_bugfix_validation=is_labeled_bugfix_validation,
            allow_no_tests=is_flaky_check or is_targeted_check,
        )
        test_run_completed = ft_res_processor.run_completed
        if is_bugfix_validation:
            # The job name carries only the architecture, so a row is attributable
            # to a build type only through this label. Set before it is published.
            for r in test_result.results:
                r.set_label(build_types[0])

        # Before any teardown, so an overrun there cannot cost the results.
        # `results + [test_result]` is the shape `R` is built from below, so the
        # CIDB insert still finds the per-test rows under the "Tests" sub-result.
        checkpoint_collected_results(
            info.job_name, results + [test_result], info.is_local_run
        )

        # Run additional build types for bugfix validation.
        # Exit early on first failure to avoid duplicate test names,
        # workspace pollution, and to preserve logs for analysis.
        # Fatal message checking (CHECK_ERRORS) is done per-build-type here
        # rather than in the outer CHECK_ERRORS stage, so that crashes in any
        # build type are detected even when logs are cleaned between builds.
        if is_bugfix_validation:
            # Check fatal messages for the first build type before cleaning logs
            first_bt_fatals = CH.check_fatal_messages_in_logs()
            for r in first_bt_fatals:
                r.set_label(build_types[0])
            reconcile_bugfix_crash_repro(test_result, first_bt_fatals)

            # The labels and fatal rows above are the first build's final state, and the
            # next iteration stops the server before producing anything new.
            checkpoint_collected_results(
                info.job_name, results + [test_result], info.is_local_run
            )

            if test_result.is_ok():
                for bugfix_bt in build_types[1:]:
                    print(f"\n=== Bugfix validation with {bugfix_bt} ===")
                    # Stop the server before overwriting the binary: on Linux,
                    # `cp` over a running ELF fails with `Text file busy`,
                    # and `strict=True` ensures a failed switch is not ignored.
                    # Use `stop_server` rather than `terminate` so the auxiliary
                    # services (Kafka/Redpanda, SeaweedFS) started
                    # in the outer setup keep running for the next build type;
                    # `terminate` would tear them down, making Kafka/SeaweedFS tests
                    # spuriously "reproduce" a bug under later build types.
                    # `stop_server` does not guarantee that every descendant
                    # process (transient `clickhouse-client` invocations, stray
                    # workers) has released the binary by the time we replace
                    # it, so unlink the destination first: any process still
                    # holding the old inode keeps executing from it, while
                    # `cp` creates a fresh inode for the new binary.
                    CH.stop_server()
                    Shell.run(
                        f"rm -f {ch_path}/clickhouse && "
                        f"cp {temp_dir}/clickhouse_{bugfix_bt} {ch_path}/clickhouse",
                        verbose=True,
                        strict=True,
                    )
                    Shell.run(
                        f"chmod +x {ch_path}/clickhouse",
                        verbose=True,
                        strict=True,
                    )
                    # The downloaded build-type binaries are self-extracting:
                    # the first invocation decompresses the real ELF in place.
                    # Trigger that synchronously here - exactly as the install
                    # stage does via `clickhouse-server --version` - instead of
                    # letting the server self-extract during `start`.
                    # Decompressing a sanitizer binary takes longer than
                    # `start`'s 15s pid-file wait, so the swap would otherwise
                    # time out; worse, a later `clickhouse local` (log scraping)
                    # racing the half-written binary fails with
                    # `open: Is a directory`.
                    Shell.run(
                        "clickhouse-server --version",
                        verbose=True,
                        strict=True,
                    )
                    CH.clean_logs()
                    # The server memory cap must follow the binary being
                    # launched (see the install-stage comment): sanitizer
                    # builds get the tighter 0.7 ratio, the debug build
                    # reverts to the server default. The config tree is not
                    # reinstalled on a binary swap, so the override written
                    # for the previous build type would otherwise persist.
                    if any(san in bugfix_bt for san in SANITIZERS):
                        CH.set_memory_ratio(0.7)
                    else:
                        CH.reset_memory_ratio()
                    # The configs `install.sh` selects by build flavour must follow
                    # the binary for the same reason: decided for `build_types[0]`,
                    # one of them makes the swapped-in server reject its own settings.
                    CH.install_build_type_configs()
                    # Fail closed if the server cannot come back up after the
                    # binary swap: running tests against a dead server would
                    # produce `Server died` FAILs that the bugfix inverter
                    # then flips into a successful reproduction, even though
                    # the selected binary never became ready. Record an ERROR
                    # row (preserved by `invert_bugfix_validation_status`) and
                    # stop before running tests for this build type.
                    if not (CH.start() and CH.wait_ready()):
                        startup_error = Result(
                            name=f"Server startup ({bugfix_bt})",
                            status=Result.Status.ERROR,
                            info="Server failed to start after switching to the "
                            f"{bugfix_bt} binary",
                        )
                        startup_error.set_label(bugfix_bt)
                        test_result.results.append(startup_error)
                        test_result.status = Result.Status.ERROR
                        break

                    # `start` wipes the server data directory (`run_path0`), so
                    # the environment built once in the START stage is gone: for
                    # stateful suites, reload the stateful data and the
                    # `system.zookeeper` config. Auxiliary services
                    # (Kafka/Redpanda, SeaweedFS) keep running across `stop_server`,
                    # so only the server-side state has to be rebuilt. Without
                    # this a stateful changed test fails only because
                    # `test.hits`/`datasets`/the auxiliary ZooKeeper row
                    # disappeared, and the bugfix inverter reports that false
                    # failure as a successful bug reproduction.
                    reprepared = True
                    reprepare_error = None
                    if has_stateful_tests:
                        # Split the two sub-steps so the persisted Environment
                        # setup row names the operation that actually failed
                        # instead of collapsing both into the generic "failed to
                        # re-prepare stateful data" bucket.
                        if not CH.prepare_stateful_data(
                            with_s3_storage=is_s3_storage,
                            is_db_replicated=is_database_replicated,
                            no_stateful=is_no_stateful,
                            build_type=bugfix_bt,
                            step_timeout=stateful_prep_step_timeout(info),
                        ):
                            # Prefer the concrete sub-command + ClickHouse error
                            # captured by prepare_stateful_data() over the generic
                            # message, so the (intermittent, msan) re-prepare
                            # failure is diagnosable in CIDB test_context_raw.
                            reprepared = False
                            reprepare_error = (
                                CH.stateful_setup_error
                                or "failed to re-prepare stateful data"
                            )
                        elif not CH.insert_system_zookeeper_config():
                            reprepared = False
                            reprepare_error = "insert_system_zookeeper_config failed"
                    if not reprepared:
                        info_text = (
                            "Failed to re-prepare the test environment "
                            f"after switching to the {bugfix_bt} binary"
                        )
                        if reprepare_error:
                            info_text += f" ({reprepare_error})"
                        setup_error = Result(
                            name=f"Environment setup ({bugfix_bt})",
                            status=Result.Status.ERROR,
                            info=info_text,
                        )
                        setup_error.set_label(bugfix_bt)
                        test_result.results.append(setup_error)
                        test_result.status = Result.Status.ERROR
                        break

                    ft_res_processor_bt = FTResultsProcessor(wd=temp_dir)
                    bt_runner_exit_code = run_tests(
                        batch_num=0,
                        batch_total=0,
                        tests=tests,
                        extra_args=runner_options,
                        random_order=True,
                        rerun_count=1,
                        build_type=bugfix_bt,
                    )
                    bt_result = ft_res_processor_bt.run(
                        runner_exit_code=bt_runner_exit_code,
                        is_bugfix_validation=is_labeled_bugfix_validation,
                    )
                    for r in bt_result.results:
                        r.set_label(bugfix_bt)
                    # Until this call the file holds the previous build type's
                    # rows, and the fatal scan below runs before the next one.
                    # Re-assigned after that scan, which can change both.
                    test_result.results = bt_result.results
                    test_result.status = bt_result.status
                    checkpoint_collected_results(
                        info.job_name, results + [test_result], info.is_local_run
                    )

                    # Check fatal messages for this build type. As with the
                    # first build type, a `BLOCKER` fatal is the bug crashing
                    # the master binary, not infra: reuse the same downgrade so
                    # a crash-only repro on a later build type
                    # (amd_tsan / amd_msan / amd_debug) is counted as a
                    # reproduction instead of being restored to `ERROR` and
                    # preserved as inconclusive by the inverter.
                    bt_fatals = CH.check_fatal_messages_in_logs()
                    for r in bt_fatals:
                        r.set_label(bugfix_bt)
                    reconcile_bugfix_crash_repro(bt_result, bt_fatals)

                    test_result.results = bt_result.results
                    test_result.status = bt_result.status
                    # Per build type, not once after the loop: this REPLACES the
                    # results, and the next iteration stops the server and
                    # re-prepares the environment before producing any new ones.
                    checkpoint_collected_results(
                        info.job_name, results + [test_result], info.is_local_run
                    )
                    debug_files += ft_res_processor_bt.debug_files

                    if not bt_result.is_ok():
                        break

            # Every exit from this block passes here, including the breaks that
            # skip the in-loop call: the build-type labels, the reconciled fatal
            # rows and the startup/setup ERROR rows all land after it.
            checkpoint_collected_results(
                info.job_name, results + [test_result], info.is_local_run
            )

        if not info.is_local_run and not is_clock_offset:
            CH.stop_log_exports()

        results.append(test_result)
        debug_files += ft_res_processor.debug_files

        results[-1].set_timing(stopwatch=stop_watch_)
        if results[-1].info:
            job_info = results[-1].info
            results[-1].info = ""

        res = results[-1].is_ok()

    if JobStages.DIAGNOSTICS in stages and test_result and test_result.is_failure():
        diag_stopwatch = Utils.Stopwatch()
        failed_tests_seen = set()
        failed_tests = []
        has_errors = False
        for t in test_result.results:
            if t.is_failure() and t.name and t.name[0].isdigit():
                if t.name not in failed_tests_seen:
                    failed_tests_seen.add(t.name)
                    failed_tests.append(t.name)
            elif t.is_error():
                has_errors = True
                print(
                    "NOTE: Skipping diagnostics because the main test run ended with errors"
                )
                break

        if has_errors:
            pass
        elif len(failed_tests) > 10:
            results.append(
                Result(
                    name="Diagnostics",
                    status=Result.Status.SKIPPED,
                    info="Too many failed tests",
                ).set_timing(stopwatch=diag_stopwatch)
            )
        elif failed_tests:
            memory_limit = stateless_memory_limit(Info().job_name)
            # Rerun in the same mode as the main run. Without these flags a
            # failure specific to `DBReplicated` or to the s3/azure/encrypted
            # disk passes every rerun and is wrongly diagnosed as flaky.
            diag_mode_args = "".join(
                f" {flag}"
                for flag in DIAGNOSTICS_MODE_RUNNER_ARGUMENTS
                if flag in runner_options.split()
            )
            diag_command = (
                f"clickhouse-test --testname --check-zookeeper-session --hung-check"
                f" --memory-limit {memory_limit} --trace --capture-client-stacktrace"
                f" --queries ./tests/queries --shard --zookeeper"
                f" --diagnose-random-settings"
                f" --random-settings-diagnostics-dir {diagnostics_dir}"
                f" --no-random-settings --no-random-merge-tree-settings"
                f"{diag_mode_args}"
                f" -- {' '.join(failed_tests)}"
            )
            print(f"Running diagnostics for {len(failed_tests)} test(s)...")
            diag_exit_code = Shell.run(diag_command, verbose=True)

            # Read diagnostics results and prepend to original test info
            diag_results_path = os.path.join(
                diagnostics_dir, "random_settings_diagnostics_results.jsonl"
            )
            diag_results = {}
            if os.path.isfile(diag_results_path):
                with open(diag_results_path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            entry = json.loads(line)
                            diag_results[entry["test_name"]] = entry
            label_map = {
                "setting": Result.Label.SETTING_VALUE,
                "flaky": Result.Label.FLAKY,
                "reproducible": Result.Label.REPRODUCIBLE,
            }
            for test_case in test_result.results:
                diag = diag_results.get(test_case.name)
                if not diag:
                    continue
                if diag.get("diagnosis"):
                    test_case.info = diag["diagnosis"] + "\n" + test_case.info
                label_key = diag.get("label", "")
                if label_key in label_map:
                    test_case.set_label(label_map[label_key])
            if diag_exit_code != 0:
                diag_status = Result.Status.FAIL
                diag_info = (
                    f"Diagnostics runner exited with code {diag_exit_code}; "
                    f"diagnosed {len(diag_results)} out of {len(failed_tests)} failed test(s)"
                )
            else:
                diag_status = Result.Status.OK
                diag_info = (
                    f"Diagnosed {len(diag_results)} out of {len(failed_tests)} failed test(s)"
                )
            results.append(
                Result(
                    name="Diagnostics",
                    status=diag_status,
                    info=diag_info,
                ).set_timing(stopwatch=diag_stopwatch)
            )

    if args.debug:
        print("\n\n=== Debug mode enabled, starting clickhouse-client ===\n")
        subprocess.call("clickhouse-client", shell=True)

    CH.terminate()

    reset_success = False
    if (
        test_result
        and not test_result.is_error()
        and JobStages.COLLECT_COVERAGE in stages
    ):
        print("Collect coverage")
        os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
        results.append(
            Result.from_commands_run(
                name="Collect coverage",
                command=lambda: CoverageExporter(
                    src=CH,
                    dest=cidb_cluster,
                    job_name=info.job_name,
                ).do(),
            )
        )
        if results[-1].is_ok():
            reset_success = True

    if test_result and JobStages.CHECK_ERRORS in stages:
        print("Check fatal errors")
        sw_ = Utils.Stopwatch()
        results.append(
            Result.create_from(
                name="Check errors",
                results=CH.check_fatal_messages_in_logs(),
                status=Result.Status.OK,
                stopwatch=sw_,
            )
        )
        # fatal failures found in logs represented as normal test cases
        test_result.extend_sub_results(results[-1].results)
        results[-1].results = []

    # `invert_bugfix_validation_status` below rewrites a reproduced failure to
    # `OK` (and a no-repro to `SKIPPED`), both of which `Result.is_ok` accepts.
    # The collect-logs gate must see the run's real outcome, or a bugfix
    # validation job that reproduced a crash would attach neither its cores nor
    # its full logs.
    # A setup failure never reaches the test stage, so `test_result` stays None
    # and a predicate reading it alone sees "nothing failed".
    setup_failed = test_result is None and not res
    test_run_failed = (bool(test_result) and not test_result.is_ok()) or setup_failed

    # invert result status for bugfix validation
    bugfix_validation_no_repro = False
    if is_labeled_bugfix_validation and test_result:
        # `invert_bugfix_validation_status` returns True when the bug did not
        # reproduce on this arch. In that case it sets `test_result` to
        # SKIPPED; the SKIPPED status must also be propagated to the top-level
        # `R` below, because `Result.create_from` treats SKIPPED child results
        # as benign and defaults the parent status to OK - which would let the
        # post-hook in `new_tests_check.py` count this per-arch job as a
        # validation via `is_success()`.
        bugfix_validation_no_repro = invert_bugfix_validation_status(test_result)

    if JobStages.COLLECT_LOGS in stages:
        print("Collect logs")

        def collect_logs():
            CH.prepare_logs(all=test_run_failed, info=info)

        results.append(
            Result.from_commands_run(
                name="Collect logs",
                command=collect_logs,
            )
        )
        if test_result and CH.extra_tests_results:
            attach_post_verdict_artifacts(
                test_result,
                CH.extra_tests_results,
                preserve_verdict=is_labeled_bugfix_validation,
            )

    # Decide whether to block the CI pipeline on test failures
    force_ok_exit = False
    if test_result:
        failures_cnt = len([r for r in test_result.results if not r.is_ok()])
        if failures_cnt > 0 and failures_cnt < 2:
            print(
                f"NOTE: Failed {failures_cnt} tests - do not block pipeline, exit with 0"
            )
            force_ok_exit = True
        elif failures_cnt > 0 and "ci-non-blocking" in info.pr_labels:
            print(
                f"NOTE: Failed {failures_cnt} tests, label 'ci-non-blocking' is set - do not block pipeline - exit with 0"
            )
            force_ok_exit = True
    if is_llvm_coverage and test_result:
        # do not block pipeline on amd_llvm_coverage job failures
        print("NOTE: LLVM coverage job - do not block pipeline - exit with 0")
        force_ok_exit = True
    if is_bugfix_validation:
        # Per-arch bugfix-validation jobs are advisory: their pass/fail status
        # records "did the bug reproduce on this arch?", not whether the PR
        # should be blocked. Setting `do_not_block_pipeline_on_failure=True`
        # marks the job as non-blocking so downstream jobs are not dropped
        # when this job reports FAIL. The process itself still exits with
        # the natural status (`Result.complete_job` calls `sys.exit(1)` on
        # non-OK results); the non-blocking flag is metadata for the
        # pipeline scheduler. The PR-merge-blocking decision lives in the
        # `new_tests_check.py` workflow post-hook, which OR's the per-arch
        # bugfix-validation job statuses.
        print(
            "NOTE: Bugfix validation job - marking as non-blocking; "
            "failure here will not block downstream pipeline jobs "
            "(process exit code still reflects the actual job status)"
        )
        force_ok_exit = True

    if test_result:
        test_result.sort()

    # Attach the abort-time stacktrace dumps: they are outside the server log
    # dir `prepare_logs` globs, and stdout keeps only a trimmed preview. Outside
    # the COLLECT_LOGS stage, which per-test-coverage jobs remove entirely.
    debug_files += collect_stacktrace_logs(Utils.cwd())

    R = Result.create_from(
        results=results,
        stopwatch=stop_watch,
        files=CH.logs + debug_files,
        info=" ".join(x for x in (autopr_mode_note, clock_offset_note, job_info) if x),
    )

    if bugfix_validation_no_repro:
        # See the comment above where `bugfix_validation_no_repro` is set.
        # `R` is otherwise OK because `Result.create_from` skips over SKIPPED
        # children when deriving the parent status. Mirror the per-arch
        # integration-test path (`integration_test_job.py`) and set SKIPPED on
        # `R` directly so the post-hook does not treat this arch as a
        # validation.
        R.set_status(Result.Status.SKIPPED).set_info(
            "Bug does not reproduce on this arch - bugfix validation N/A"
        )

    if is_llvm_coverage and not is_per_test_coverage:
        print("Collecting and merging LLVM coverage files...")
        Shell.get_output("pwd", verbose=True).strip().split("\n")
        profraw_files = (
            Shell.get_output("find . -name '*.profraw'", verbose=True)
            .strip()
            .split("\n")
        )
        profraw_files = [f.strip() for f in profraw_files if f.strip()]

        # Name the profile after this job's own coverage artifact, so the
        # aggregation can tell which shards arrived from the filenames alone.
        # JOB_CONFIG has been through dump()/get() by the time a job body runs,
        # so it is a plain dict here.
        _provides = (info.job_config or {}).get("provides")
        assert (
            isinstance(_provides, list)
            and len(_provides) == 1
            and isinstance(_provides[0], str)
            and _provides[0]
        ), f"expected exactly one provided artifact name, got {_provides!r}"
        merged_file = f"./{_provides[0]}.profdata"

        # llvm-profdata truncates its -o target in place instead of replacing it,
        # so a stale profile at the target name must be removed before deciding
        # whether to merge at all - otherwise a skipped or failed merge would let
        # the uploader publish the stale file as this shard's contribution.
        if os.path.exists(merged_file):
            print(f"Removing pre-existing {merged_file}")
            os.unlink(merged_file)

        # A missing test_result means the test stage never ran, and an incomplete
        # run (unexpected termination, server death, kill by signal, early stop)
        # leaves .profraw files that understate coverage. A completed run with
        # failed tests still publishes. `test_result.status` is not enough here:
        # aborts are reported as `FAIL`, and the check-errors aggregation can turn
        # a runner-level `ERROR` into `FAIL`.
        if test_result is None or not test_run_completed:
            _gate_reason = (
                "the test stage did not run"
                if test_result is None
                else "the test run did not complete"
            )
            print(
                f"ERROR: {_gate_reason}, so this shard's coverage is incomplete; "
                f"publishing no profile"
            )
            profraw_files = []

        # A zero-length .profraw is silently accepted by llvm-profdata at every
        # --failure-mode, so it would drop one process's coverage with no signal.
        # Treat it as an incomplete shard and publish no profile.
        _empty_files = [f for f in profraw_files if os.path.getsize(f) == 0]
        if _empty_files:
            print(
                f"ERROR: {len(_empty_files)} .profraw files are empty, so this shard's "
                f"coverage is incomplete; publishing no profile: {', '.join(_empty_files)}"
            )
            profraw_files = []

        if profraw_files:
            print(f"Found {len(profraw_files)} .profraw files:")
            for f in profraw_files:
                try:
                    size_bytes = os.path.getsize(f)
                    print(f"  {size_bytes:>12} bytes | {f}")
                except OSError:
                    continue

            # Auto-detect available LLVM profdata tool
            llvm_profdata = None
            for ver in ["23", "22", "21", "20", "18", "19", "17", "16", ""]:
                cmd = f"llvm-profdata{'-' + ver if ver else ''}"
                if Shell.check(f"command -v {cmd}", verbose=False):
                    llvm_profdata = cmd
                    break

            if not llvm_profdata:
                print("ERROR: llvm-profdata not found in PATH")
            else:
                print(f"Using {llvm_profdata} to merge coverage files")

                # --failure-mode=any makes the merge all-or-nothing: on any invalid
                # input it exits non-zero and writes no file, so the shard is simply
                # absent (and the aggregate job reports SKIPPED with the shard name)
                # instead of contributing a silently short profile.
                merge_cmd = f"{llvm_profdata} merge -sparse -failure-mode=any {' '.join(profraw_files)} -o {merged_file} 2>&1"
                merge_output = Shell.get_output(merge_cmd, verbose=True)

                # Attach profdata file to the result report so it is uploaded
                # unconditionally (even when tests fail) and visible in the CI report.
                if os.path.exists(merged_file):
                    R.files.append(merged_file)
                    # The job's goal is only to collect coverage: once the
                    # profile of a completed run is published, failed tests do
                    # not make the job fail. They stay visible in sub-results.
                    # Except in a pull request, where a shard can be the only run of its
                    # configuration: there failed tests must fail the merge check.
                    if info.pr_number <= 0:
                        reset_success = True
                else:
                    print(f"ERROR: coverage merge produced no profile:\n{merge_output}")

        else:
            print("No usable .profraw files found for coverage")

    if reset_success:
        # coverage jobs ignore test failures
        R.set_success()

    R.complete_job(do_not_block_pipeline_on_failure=force_ok_exit)


if __name__ == "__main__":
    main()
