"""Starting and gating the MasterTests workflow (ci/workflows/master_tests.py).

MasterTests runs the master test jobs on the newest master head and reuses the
builds MasterCI made for that commit through the job cache.

  - `start_master_tests` runs hourly in the Hourly workflow (ci/workflows/hourly.py)
    and dispatches MasterTests on the master head unless a run on that head is
    already queued, running, or got past its Config Workflow, i.e. when nothing was
    merged since. The decision is made before a run exists: a run's Config Workflow
    resets the workflow report of its commit before any hook runs, so a run that
    only decided to skip would replace the failing report of an already tested
    head with a green one.

  - `wait_for_master_builds` (pre-hook of MasterTests) waits until MasterCI has
    finished the builds the test jobs need for the head commit. The cache lookup
    runs after the pre-hooks, so once the builds are done they are cache hits and
    are not built a second time. If one of them failed in MasterCI the run fails:
    there is nothing to test. If MasterCI never shows a run on the commit it fails
    after a short creation budget: GitHub creates the run seconds after the push,
    so an absence that long is permanent. A run seen once keeps the full build
    wait, since a later empty answer is not a dispatch that never happened. It
    also sets the commit authors of the batch, so that the Slack feed notifies
    everyone whose commit the run tests, not only the head commit's author.

A workflow_dispatch on any ref other than master fails at once: MasterCI only
builds pushes to master, so there would be no builds to wait for.

This is the same gate as `PrivateMasterTests` uses in the private repository,
except that there the hourly skip is decided inside the run.
"""

import time

from praktika._environment import _Environment
from praktika.gh import GH
from praktika.gh_auth import GHAuth

from ci.defs.defs import BASE_BRANCH
from ci.workflows.master import master_test_build_jobs

MASTER_WORKFLOW_FILE = "master.yml"
TESTS_WORKFLOW_FILE = "master_tests.yml"
CONFIG_JOB_NAME = "Config Workflow"
ROBOT_TOKEN_SECRET_NAME = "ROBOT_CLICKHOUSE_COMMIT_TOKEN"
# MasterCI finishes the builds the tests need 19 minutes after its first job starts
# at p50, 28 at p90 and 43 at p99 (public CIDB, 2026-12-01..2026-12-10). The wait in
# the runner queue before that is not included: when the build runners are backed up,
# builds can wait for hours (on 2026-10-13 private master builds started 2.4 hours
# after the push). The Config Workflow timeout (WAIT_TIMEOUT_SEC + 30 minutes) must
# stay below the GitHub default job timeout of 6 hours.
WAIT_TIMEOUT_SEC = 5 * 3600
# GitHub creates the run itself within seconds of the push, long before its builds
# start: of the 1001 master commits of 2026-11-16..2026-11-23, 999 got one at 6
# seconds at p50 and 26 at most. One still missing this long was never created.
RUN_ABSENT_TIMEOUT_SEC = 10 * 60
POLL_INTERVAL_SEC = 60
# `gh` below holds the one installation token the Config Workflow minted before
# the pre-hooks, and installation tokens expire in about an hour.
GH_AUTH_REFRESH_SEC = 30 * 60
# The GitHub API answers 5xx and 429 now and then (a single HTTP 502 failed run
# 38248084450), so retry them with a backoff from 4 s up to 60 s.
GH_API_ATTEMPTS = 5

def _gh_api_lines(path, jq, paginate=True):
    output = GH.get_output_with_retries(
        f"gh api {'--paginate ' if paginate else ''}'{path}' --jq '{jq}'",
        verbose=True,
        strict=True,
        retries=GH_API_ATTEMPTS,
    )
    return [line for line in output.splitlines() if line]


def _run_jobs(repo, run_id):
    """Job name -> (status, conclusion) of the latest attempt of a run."""
    jobs = {}
    for line in _gh_api_lines(
        f"repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100",
        '.jobs[] | [.name, .status, (.conclusion // "")] | @tsv',
    ):
        name, status, conclusion = (line.split("\t") + [""])[:3]
        jobs[name] = (status, conclusion)
    return jobs


def _master_run(repo, sha):
    """(run id, status) of the MasterCI run of the commit, None if not created yet."""
    runs = _gh_api_lines(
        f"repos/{repo}/actions/workflows/{MASTER_WORKFLOW_FILE}/runs?head_sha={sha}&event=push&per_page=100",
        ".workflow_runs[] | [.id, .status] | @tsv",
    )
    if len(runs) > 1:
        raise RuntimeError(
            f"Expected at most one MasterCI run for [{sha}], found [{runs}]"
        )
    if not runs:
        return None
    run_id, status = runs[0].split("\t")
    return run_id, status


def _tests_runs(repo):
    """(run id, head sha, status) of the recent runs of this workflow, newest first."""
    runs = []
    for line in _gh_api_lines(
        f"repos/{repo}/actions/workflows/{TESTS_WORKFLOW_FILE}/runs?branch=master&per_page=50",
        ".workflow_runs[] | [.id, .head_sha, .status] | @tsv",
        paginate=False,
    ):
        run_id, head_sha, status = line.split("\t")
        runs.append((int(run_id), head_sha, status))
    return runs


def _config_succeeded(repo, run_id):
    status, conclusion = _run_jobs(repo, run_id).get(CONFIG_JOB_NAME, ("", ""))
    return status == "completed" and conclusion == "success"


def _set_batch_authors(env, runs):
    # The batch starts after the head of the latest earlier run that got past
    # its Config Workflow: a run that failed or timed out waiting for the builds
    # tested nothing, so its commits belong to this batch.
    previous = next(
        (
            head_sha
            for run_id, head_sha, _ in runs
            if run_id < int(env.RUN_ID)
            and head_sha != env.SHA
            and _config_succeeded(env.REPOSITORY, run_id)
        ),
        None,
    )
    if previous is None:
        print(
            "NOTE: No earlier tested run on another head, the batch is the head commit"
        )
        return
    # The Config Workflow checkout is shallow, so ask the API instead of git log.
    commits = _gh_api_lines(
        f"repos/{env.REPOSITORY}/compare/{previous}...{env.SHA}?per_page=100",
        '.commits[] | [.sha[0:12], .commit.author.email, (.commit.message | split("\\n")[0])] | @tsv',
    )
    print(f"Tested batch [{previous}..{env.SHA}]:")
    print("\n".join(commits))
    emails = [(line.split("\t") + [""])[1] for line in commits]
    authors = sorted({e for e in emails if "@" in e and "+" not in e})
    print(f"Commit authors of the batch: {authors}")
    env.COMMIT_AUTHORS = authors
    env.JOB_KV_DATA["commit_authors"] = authors
    env.dump()


def _check_master_branch(env):
    if env.BRANCH != BASE_BRANCH:
        raise RuntimeError(
            f"[{env.WORKFLOW_NAME}] runs only on [{BASE_BRANCH}], got [{env.BRANCH}]: "
            "MasterCI builds only pushes to it, so there are no builds to test"
        )


def wait_for_master_builds():
    env = _Environment.get()
    repo, sha = env.REPOSITORY, env.SHA
    assert repo and sha, "Repository and commit sha must be known"
    _check_master_branch(env)

    runs = _tests_runs(repo)
    # Jobs read `changed_files` (`store_data.py` sets it in MasterCI) to narrow what
    # they run when only test files changed. The diff of the head commit does not
    # describe the whole batch, so store no changed files: every job runs in full.
    env.JOB_KV_DATA["changed_files"] = []
    env.dump()
    _set_batch_authors(env, runs)
    return _wait_for_builds(repo, sha, [j.name for j in master_test_build_jobs])


def _wait_for_builds(repo, sha, build_job_names):
    required = [CONFIG_JOB_NAME, *build_job_names]
    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    # The budget ends at the first sighting: an empty answer after one is a
    # deleted run or a transient list read, not a dispatch that never happened,
    # and the builds of such a run are owed the full wait.
    absent_deadline = time.monotonic() + RUN_ABSENT_TIMEOUT_SEC
    run_seen = False
    next_gh_auth = time.monotonic() + GH_AUTH_REFRESH_SEC
    while True:
        if time.monotonic() >= next_gh_auth:
            # `GHAuth.auth` mints at most once per process, so force it. No
            # workflow: resolving one here re-mangles the shared jobs and
            # changes their cache keys.
            if GHAuth.auth(force=True, no_strict=True):
                next_gh_auth = time.monotonic() + GH_AUTH_REFRESH_SEC
        master_run = _master_run(repo, sha)
        if master_run is None:
            if not run_seen and time.monotonic() > absent_deadline:
                raise RuntimeError(
                    f"GitHub created no MasterCI run for [{sha}] within "
                    f"{RUN_ABSENT_TIMEOUT_SEC // 60} minutes of this gate starting, "
                    "so there will be no builds to test. Once master advances to a "
                    "head that has one, its run tests this commit in that batch."
                )
            run_id, pending = None, ["MasterCI run"]
        else:
            run_seen = True
            run_id, run_status = master_run
            run_url = f"https://github.com/{repo}/actions/runs/{run_id}"
            jobs = _run_jobs(repo, run_id)
            pending = []
            for name in required:
                if name not in jobs and run_status == "completed":
                    raise RuntimeError(
                        f"MasterCI run {run_url} for [{sha}] has no job [{name}]"
                    )
                status, conclusion = jobs.get(name, ("", ""))
                if status != "completed":
                    pending.append(name)
                    continue
                allowed = ["success"]
                if name != CONFIG_JOB_NAME:
                    # A build that was a cache hit in MasterCI is skipped there.
                    allowed.append("skipped")
                if conclusion not in allowed:
                    raise RuntimeError(
                        f"MasterCI job [{name}] concluded [{conclusion}] for [{sha}] "
                        f"in {run_url}, there are no builds to test"
                    )
        if not pending:
            print(
                f"MasterCI run [{run_id}] has finished the required builds for [{sha}]"
            )
            return True
        if time.monotonic() > deadline:
            raise TimeoutError(
                f"MasterCI has not finished {pending} for [{sha}] within "
                f"{WAIT_TIMEOUT_SEC // 60} minutes"
            )
        print(f"Waiting for MasterCI {pending} on [{sha}]")
        time.sleep(POLL_INTERVAL_SEC)


def _master_head(repo):
    lines = _gh_api_lines(
        f"repos/{repo}/commits/{BASE_BRANCH}", ".sha", paginate=False
    )
    assert len(lines) == 1, f"Unexpected answer for the {BASE_BRANCH} head: {lines}"
    return lines[0]


def master_tests_run_needed(repo, head, runs):
    """Whether MasterTests has to be started on `head`, and why (or why not)."""
    for run_id, head_sha, status in runs:
        if head_sha != head:
            continue
        if status != "completed":
            return False, f"run [{run_id}] on [{head}] is [{status}]"
        if _config_succeeded(repo, run_id):
            return False, f"[{head}] was already tested by run [{run_id}], nothing was merged since"
    # No run on the head, or only runs whose Config Workflow failed (e.g. a MasterCI
    # build failed or the wait timed out): those tested nothing.
    return True, f"[{head}] has no MasterTests run that tested it"


def start_master_tests():
    import os

    from praktika import Secret

    repo = os.environ.get("GITHUB_REPOSITORY", "ClickHouse/ClickHouse")
    head = _master_head(repo)
    needed, reason = master_tests_run_needed(repo, head, _tests_runs(repo))
    print(f"NOTE: {reason}")
    if not needed:
        return True
    # `gh workflow run` needs the `actions:write` scope, which the CI app token does
    # not have, so dispatch with the robot token, as `auto_release_job.py` does.
    os.environ["GH_TOKEN"] = Secret.Config(
        name=ROBOT_TOKEN_SECRET_NAME, type=Secret.Type.GH_SECRET
    ).get_value()
    GH.get_output_with_retries(
        f"gh workflow run {TESTS_WORKFLOW_FILE} --repo {repo} --ref {BASE_BRANCH}",
        strict=True,
        # No retry: a dispatch that GitHub accepted but answered with an error would
        # start a second run on the same head. A failed dispatch is redone next hour.
        retries=1,
    )
    print(f"Dispatched {TESTS_WORKFLOW_FILE} on [{BASE_BRANCH}] (head [{head}])")
    return True


if __name__ == "__main__":
    from praktika.result import Result

    Result.create_from(
        results=[
            Result.from_commands_run(
                name="Dispatch MasterTests on the master head",
                command=start_master_tests,
            )
        ]
    ).complete_job()
