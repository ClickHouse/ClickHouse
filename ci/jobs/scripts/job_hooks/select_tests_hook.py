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
import os
import traceback

from ci.jobs.scripts.find_tests import (
    PREHOOK_SELECTION_MANIFEST,
    GitHubUnavailableError,
    Targeting,
)
from ci.praktika.cidb import CIDBTimeoutError
from ci.praktika.info import Info
from ci.praktika.result import Result


def _ensure_github_token():
    """`Targeting._github_get` reads `GITHUB_TOKEN`; the runner may expose the
    read token as `PRAKTIKA_GITHUB_READ_TOKEN` instead (see runner.py). Mirror
    its precedence so the diff fetch is authenticated on the host."""
    if not os.environ.get("GITHUB_TOKEN"):
        token = os.environ.get("PRAKTIKA_GITHUB_READ_TOKEN")
        if token:
            os.environ["GITHUB_TOKEN"] = token


def check():
    info = Info()
    # The parameter is part of the job name, e.g.
    # "Stateless tests (arm_asan_ubsan, targeted)". Only the targeted checks
    # select from CIDB; every other job that shares this pre-hook is a no-op.
    if "targeted" not in info.job_name.lower():
        print(f"[{info.job_name}] is not a targeted check - nothing to select")
        return True

    _ensure_github_token()

    targeter = Targeting(info=info)
    assert targeter.job_type, f"Unsupported job type for [{info.job_name}]"

    try:
        # Stateless adds the PR's changed/new tests; integration ignores the
        # flag. This is the same call both targeted jobs made in-docker.
        tests, selection_result = targeter.get_all_relevant_tests_with_info(
            include_changed_tests=True
        )
        payload = {
            "status": "ok",
            "tests": tests,
            "selection_diagnostics": targeter.selection_diagnostics,
            "selection_result": Result.to_dict(selection_result),
        }
        print(f"[{info.job_name}] selected {len(tests)} tests")
    except (CIDBTimeoutError, GitHubUnavailableError) as ex:
        payload = {
            "status": (
                "cidb_timeout"
                if isinstance(ex, CIDBTimeoutError)
                else "github_unavailable"
            ),
            "message": str(ex),
        }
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
