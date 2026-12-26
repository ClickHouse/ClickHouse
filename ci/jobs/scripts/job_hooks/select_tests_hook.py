"""Host-side pre-hook: run the CIDB/GitHub-backed test selection for the
targeted stateless and integration jobs, where the CIDB connection secret is
reachable, and hand the result to the in-docker job.

`Targeting._ci_db` resolves the privileged CIDB connection from AWS SSM
(`Info.get_secret`), which needs AWS credentials. Those exist on the runner host
but not inside the job container, where the selection used to run — it failed
there with `NoCredentialsError`. A pre-hook runs on the host before docker (see
`ci/praktika/runner.py`), so the queries run where the credentials are and only
the public result (a list of test names) crosses into the container.

The result is written to `PREHOOK_SELECTION_MANIFEST` (under the gitignored,
bind-mounted `ci/tmp`), encoding either the selection or a classified failure.
`Targeting.load_prehook_selection` reads it in the job and re-raises the same
exception the in-docker selection used to raise, so the job's skip/rerun
handling is unchanged.
"""

import json
import signal
import traceback

from ci.jobs.scripts.find_tests import (
    PREHOOK_SELECTION_MANIFEST,
    GitHubUnavailableError,
    Targeting,
)
from ci.praktika.cidb import CIDBTimeoutError
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.utils import Shell

# The pre-hook runs before the job's `job.timeout` watchdog starts (that
# watchdog covers only the container run, see ci/praktika/runner.py), so a
# stalled selector — a hung smoke process or an unresponsive CIDB/GitHub — would
# otherwise run unbounded, past the job's hard timeout, without starting any
# test. Bound each part by this deadline: the smoke subprocess through Shell's
# own `timeout=` (which kills the process group), the in-process live selection
# through a wall-clock alarm. On the live-selection path expiry the job skips and
# reruns, exactly as it does for a slow CIDB.
PREHOOK_SELECTION_TIMEOUT_SECONDS = 10 * 60


class _SelectionTimeout(BaseException):
    # Deliberately NOT an `Exception`: the selection runs inside layers that
    # `except Exception` and retry (the CIDB request retry loop in
    # `ci/praktika/cidb.py`) or reclassify (`get_previously_failed_tests_with_info`'s
    # strict wrapper turns a non-timeout `Exception` into a `RuntimeError`). As a
    # `BaseException` the alarm propagates past all of them, straight to the
    # handler below, so the deadline is actually enforced as a `cidb_timeout`.
    pass


def _raise_selection_timeout(signum, frame):
    raise _SelectionTimeout(
        f"test selection exceeded the {PREHOOK_SELECTION_TIMEOUT_SECONDS}s pre-hook timeout"
    )


def check():
    info = Info()
    if info.is_local_run:
        print("Local run - the tests are not selected from CIDB")
        return True
    # The parameter is part of the job name, e.g.
    # "Stateless tests (arm_asan_ubsan, targeted)". Only the targeted checks
    # select from CIDB; every other job that shares this pre-hook is a no-op.
    if "targeted" not in info.job_name.lower():
        print(f"[{info.job_name}] is not a targeted check - nothing to select")
        return True

    # `Targeting._github_get` fetches the PR diff from the public GitHub API
    # unauthenticated, exactly as the in-docker selection did before this moved
    # host-side (see `get_diff_text`: public repos need no token).
    targeter = Targeting(info=info)
    assert targeter.job_type, f"Unsupported job type for [{info.job_name}]"

    try:
        # The selector self-test must pass before any live CIDB query: a selector
        # regression it catches (e.g. a coverage-query file-pruning bug) would
        # otherwise hit shared CIDB first. It used to run in the container ahead
        # of the in-docker selection; selection now runs here, so the guard moves
        # here with it.
        if targeter.selection_code_changed():
            # The subprocess is bounded (and, on timeout, SIGTERM/SIGKILLed on its
            # whole process group) by Shell's own watchdog. The wall-clock alarm
            # below is deliberately NOT armed around it: were the alarm to
            # interrupt Shell.run's reader join, Shell would retire its watchdog
            # without killing the child, and the child's still-open pipe would
            # keep this process from ever exiting.
            Shell.check(
                "python3 -m ci.jobs.scripts.test_selection_smoke",
                strict=True,
                timeout=PREHOOK_SELECTION_TIMEOUT_SECONDS,
            )
        # The live CIDB/GitHub selection runs in-process (no subprocess, no reader
        # threads), so a wall-clock alarm unwinds it cleanly and the process can
        # exit. Bound the whole of it.
        signal.signal(signal.SIGALRM, _raise_selection_timeout)
        signal.alarm(PREHOOK_SELECTION_TIMEOUT_SECONDS)
        try:
            # Stateless adds the PR's changed/new tests; integration ignores the
            # flag. This is the same call both targeted jobs made in-docker.
            tests, selection_result = targeter.get_all_relevant_tests_with_info(
                include_changed_tests=True
            )
        finally:
            signal.alarm(0)
        payload = {
            "status": "ok",
            "tests": tests,
            "selection_diagnostics": targeter.selection_diagnostics,
            "selection_result": Result.to_dict(selection_result),
        }
        print(f"[{info.job_name}] selected {len(tests)} tests")
    except (CIDBTimeoutError, _SelectionTimeout) as ex:
        # A slow or stalled live selection is transient: skip and rerun (not
        # cached), as the job does for a CIDB timeout.
        payload = {"status": "cidb_timeout", "message": str(ex)}
        print(f"WARNING: [{info.job_name}] test selection unavailable: {ex}")
    except GitHubUnavailableError as ex:
        payload = {"status": "github_unavailable", "message": str(ex)}
        print(f"WARNING: [{info.job_name}] test selection unavailable: {ex}")
    except Exception as ex:  # noqa: BLE001 - classified and handed to the job
        payload = {"status": "error", "message": f"{ex}\n{traceback.format_exc()}"}
        print(f"ERROR: [{info.job_name}] test selection failed: {ex}")

    PREHOOK_SELECTION_MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    PREHOOK_SELECTION_MANIFEST.write_text(json.dumps(payload) + "\n")
    # Always succeed: the job reads the manifest and reproduces the job-level
    # skip/error handling that this classification feeds. A failing pre-hook
    # would instead surface as a red "Pre Hooks" leaf and lose that handling.
    return True


if __name__ == "__main__":
    check()
