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
    finished the builds the test jobs need for the head commit. MasterCI runs on
    the native Praktika engine, so the statuses are read from its workflow result
    JSON in the report bucket (`_master_ci_report`), not from a GitHub Actions
    run. The cache lookup runs after the pre-hooks, so once the builds are done
    they are cache hits and are not built a second time. If one of them failed in
    MasterCI the run fails: there is nothing to test. If MasterCI never shows a
    report for the commit it fails after a creation budget: the orchestrator
    writes the initial report minutes after picking up the push, so an absence
    that long means the run was never triggered. A report seen once keeps the full
    build wait, since a later missing read is not a run that never happened. It
    also sets the commit authors of the batch, so that the Slack feed notifies
    everyone whose commit the run tests, not only the head commit's author.

A workflow_dispatch on any ref other than master fails at once: MasterCI only
builds pushes to master, so there would be no builds to wait for.

This is the same gate as `PrivateMasterTests` uses in the private repository,
except that there the hourly skip is decided inside the run.
"""

import gzip
import json
import time
from pathlib import Path

from praktika._environment import _Environment
from praktika.gh import GH
from praktika.info import Info
from praktika.s3 import S3
from praktika.settings import Settings
from praktika.utils import Utils

from ci.defs.defs import BASE_BRANCH
from ci.workflows.master import master_test_build_jobs

# MasterCI runs on the native Praktika engine (no GitHub Actions `master.yml` run),
# so its per-job statuses are read from its workflow result JSON in the report
# bucket, not from the Actions API.
MASTER_WORKFLOW_NAME = "MasterCI"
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
# The native orchestrator writes MasterCI's initial workflow report (every job
# PENDING) as soon as it picks up the push and runs its Config Workflow, a few
# minutes after the push. No report for this long means MasterCI was never
# triggered for the commit (e.g. the push was not enqueued), so there is nothing
# to wait for. Generous because native orchestrator pickup can lag when backed up.
RUN_ABSENT_TIMEOUT_SEC = 30 * 60
POLL_INTERVAL_SEC = 60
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


def _master_ci_report(branch, sha):
    """(top-level status, {job name: status}) of the native MasterCI workflow
    result for `sha`, or None if its report does not exist yet. Statuses are
    `Result.Status` values (OK/SKIPPED/PENDING/RUNNING/FAIL/ERROR). MasterCI runs
    on the native Praktika engine, so there is no GitHub Actions run to query; the
    per-job statuses live in its result JSON in the report bucket, written and
    updated by the orchestrator as jobs progress."""
    norm = Utils.normalize_string(MASTER_WORKFLOW_NAME)
    s3_path = f"{Settings.S3_REPORT_BUCKET}/REFs/{branch}/{sha}/{norm}/result_{norm}.json"
    local = Path(Settings.TEMP_DIR) / f"masterci_result_{sha}.json"
    if not S3.copy_file_from_s3(s3_path=s3_path, local_path=str(local), no_strict=True):
        return None
    raw = local.read_bytes()
    # Reports are uploaded gzip-encoded (Result.copy_result_to_s3); the S3 read
    # returns the stored bytes, so gunzip when the gzip magic is present.
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    data = json.loads(raw)
    statuses = {r.get("name", ""): r.get("status", "") for r in data.get("results", [])}
    return data.get("status", ""), statuses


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
    return _wait_for_builds(env.BRANCH, sha, [j.name for j in master_test_build_jobs])


def _wait_for_builds(branch, sha, build_job_names):
    required = [CONFIG_JOB_NAME, *build_job_names]
    # A required build is satisfied by OK or SKIPPED (a cache hit in MasterCI is
    # skipped there), the Config Workflow by OK only; FAIL/ERROR means there is
    # nothing to test. PENDING/RUNNING/missing means not finished yet.
    failed = ("FAIL", "ERROR")
    report_url = Info.get_specific_report_url_static(
        0, branch, sha, "", MASTER_WORKFLOW_NAME
    )
    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    # The budget ends at the first sighting: a missing report after one is a
    # transient read, not a run that never happened, and its builds are owed the
    # full wait.
    absent_deadline = time.monotonic() + RUN_ABSENT_TIMEOUT_SEC
    report_seen = False
    while True:
        report = _master_ci_report(branch, sha)
        if report is None:
            if not report_seen and time.monotonic() > absent_deadline:
                raise RuntimeError(
                    f"No MasterCI report for [{sha}] within "
                    f"{RUN_ABSENT_TIMEOUT_SEC // 60} minutes of this gate starting, "
                    "so there will be no builds to test. Once master advances to a "
                    "head that has one, its run tests this commit in that batch."
                )
            pending = ["MasterCI report"]
        else:
            report_seen = True
            top_status, jobs = report
            # The whole run (perf, clickbench, ...) may still be RUNNING while the
            # builds are done - only treat a missing required job as fatal once the
            # run itself has reached a terminal status.
            run_terminal = top_status not in ("PENDING", "RUNNING", "")
            pending = []
            for name in required:
                status = jobs.get(name, "")
                allowed = ("OK",) if name == CONFIG_JOB_NAME else ("OK", "SKIPPED")
                if status in allowed:
                    continue
                if status in failed:
                    raise RuntimeError(
                        f"MasterCI job [{name}] concluded [{status}] for [{sha}] "
                        f"in {report_url}, there are no builds to test"
                    )
                if not status and run_terminal:
                    raise RuntimeError(
                        f"MasterCI run for [{sha}] finished [{top_status}] with no "
                        f"job [{name}] in {report_url}"
                    )
                pending.append(name)
        if not pending:
            print(f"MasterCI has finished the required builds for [{sha}] ({report_url})")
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
