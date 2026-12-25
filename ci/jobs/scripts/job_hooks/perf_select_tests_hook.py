#!/usr/bin/env python3
"""Host-side pre-hook: run the PR performance test selection where the privileged
CIDB connection is reachable, and hand the result to the in-docker job.

`PerformanceSelection.select` maps the PR's changed lines to the tests that cover
them with analytical queries over the coverage history in CIDB, through
`Targeting._ci_db`, which resolves the privileged `clickhouse-test-stat-connection`
from AWS SSM (the public `play` user is rate/row/time-limited and cannot serve
them). AWS credentials exist on the runner host but not inside the job container,
where the selection used to run and failed with `NoCredentialsError`. A pre-hook
runs on the host before docker, so the queries run where the credentials are and
only the public result (a list of test names) crosses into the container.

The result is written to `PERF_SELECTION_PREHOOK_MANIFEST` (under the gitignored,
bind-mounted `ci/tmp`), encoding either the selection or a classified failure.
`load_perf_prehook_selection` reads it in the job and re-raises the same exception
the in-docker selection used to raise, so the job's skip/rerun handling is
unchanged. A no-op for every performance job that does not select (not a pull
request, release-base, nightly, Iceberg, or a full-suite run)."""

import json
import re
import signal
import traceback

from ci.jobs.scripts.performance_selection import (
    PERF_SELECTION_PREHOOK_MANIFEST,
    full_suite_reason,
    run_perf_prehook_selection,
)
from ci.praktika.info import Info

# The pre-hook runs before the job's `job.timeout` watchdog starts (that watchdog
# covers only the container run), so bound the selection here. On expiry the job
# skips and reruns, as it does for a slow CIDB. Same budget as the targeted
# stateless/integration selection pre-hook.
PREHOOK_SELECTION_TIMEOUT_SECONDS = 10 * 60


class _SelectionTimeout(BaseException):
    # A `BaseException`, not an `Exception`: the selection runs inside layers that
    # `except Exception` and retry (the CIDB request retry loop) or reclassify, so
    # the alarm must propagate past all of them to the handler below.
    pass


def _raise_selection_timeout(signum, frame):
    raise _SelectionTimeout(
        f"performance selection exceeded the {PREHOOK_SELECTION_TIMEOUT_SECONDS}s pre-hook timeout"
    )


def _job_parameter(job_name):
    """The parenthesized parameter of a parametrized job name, e.g.
    `amd_release, master_head, 1/6` of `Performance Comparison (amd_release, master_head, 1/6)`."""
    match = re.search(r"\((.*)\)", job_name)
    return match.group(1) if match else ""


def _selects(info, options):
    """Whether this job runs the CIDB-backed PR selection (see performance_tests.py):
    a pull request, `master_head`, not nightly, not Iceberg, not a full-suite run."""
    if info.is_local_run or info.pr_number <= 0:
        return False
    if "master_head" not in options or "nightly" in options:
        return False
    if any(engine in options for engine in ("iceberg_local", "iceberg_s3")):
        return False
    build_type = options[0] if options else ""
    return not full_suite_reason(info, build_type)


def check():
    info = Info()
    options = [part.strip() for part in _job_parameter(info.job_name).split(",")]
    if not _selects(info, options):
        print(f"[{info.job_name}] does not run the CIDB-backed selection - nothing to select")
        return True

    signal.signal(signal.SIGALRM, _raise_selection_timeout)
    signal.alarm(PREHOOK_SELECTION_TIMEOUT_SECONDS)
    try:
        payload = run_perf_prehook_selection(info, int(options[-1].split("/")[1]))
    except _SelectionTimeout as ex:
        payload = {"status": "cidb_timeout", "message": str(ex)}
        print(f"WARNING: [{info.job_name}] performance selection timed out: {ex}")
    except Exception as ex:  # noqa: BLE001 - classified and handed to the job
        payload = {"status": "error", "message": f"{ex}\n{traceback.format_exc()}"}
        print(f"ERROR: [{info.job_name}] performance selection failed: {ex}")
    finally:
        signal.alarm(0)

    if payload.get("status") == "ok":
        print(f"[{info.job_name}] selected {len(payload['selected'])} performance tests")
    PERF_SELECTION_PREHOOK_MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    PERF_SELECTION_PREHOOK_MANIFEST.write_text(json.dumps(payload) + "\n")
    # Always succeed: the job reads the manifest and reproduces the skip/error
    # handling from it. A failing pre-hook would surface as a red "Pre Hooks" leaf
    # and lose that handling.
    return True


if __name__ == "__main__":
    check()
