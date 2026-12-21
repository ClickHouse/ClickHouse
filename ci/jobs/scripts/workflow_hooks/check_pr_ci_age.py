"""Fails the merge group of a pull request whose PR CI run that ran last on its head
commit was created more than `MAX_PR_CI_AGE_DAYS` ago, or that has no PR CI run on its
head commit, or whose head has a PR CI run created more than that ago that ran
within it (such a run tests the old merge), or whose head's `Mergeable Check` status
is older than that (a reopened PR keeps the status of its earlier run).

A PR CI run tests the pull request merged with the master of the day the run was
created, with the jobs of that day. The merge queue runs only a subset of them.
"""

import sys
import traceback
from datetime import datetime, timedelta, timezone

from praktika.gh import GH
from praktika.info import Info
from praktika.settings import Settings

MAX_PR_CI_AGE_DAYS = 14
PR_WORKFLOW_NAME = "PR"
MERGEABLE_CHECK_STATUS = Settings.READY_FOR_MERGE_CUSTOM_STATUS_NAME

_HEAD_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) { headRefOid }
  }
}
"""

# appId 15368 is the GitHub Actions app: its check suites are the workflow runs.
_RUNS_QUERY = """
query($owner: String!, $name: String!, $sha: GitObjectID!, $context: String!) {
  repository(owner: $owner, name: $name) {
    object(oid: $sha) {
      ... on Commit {
        checkSuites(last: 100, filterBy: {appId: 15368}) {
          totalCount
          nodes {
            checkRuns(last: 1) { nodes { startedAt completedAt } }
            workflowRun { event createdAt url workflow { name } }
          }
        }
        status { context(name: $context) { createdAt } }
      }
    }
  }
}
"""


def _parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def last_pr_run(pr_number, repo):
    """The head sha of the pull request, the PR workflow run on that sha that ran last
    (`None` if there is none), a PR workflow run on that sha created more than
    `MAX_PR_CI_AGE_DAYS` ago that ran within them (`None` if there is none), and when
    the `Mergeable Check` status of that sha was posted (`None` if it has none)."""
    owner, name = repo.split("/", 1)
    data = GH._gh_graphql_json(
        _HEAD_QUERY, {"owner": owner, "name": name, "number": int(pr_number)}
    )
    head_sha = data["data"]["repository"]["pullRequest"]["headRefOid"]

    data = GH._gh_graphql_json(
        _RUNS_QUERY,
        {
            "owner": owner,
            "name": name,
            "sha": head_sha,
            "context": MERGEABLE_CHECK_STATUS,
        },
    )
    commit = data["data"]["repository"]["object"] or {}
    mergeable_check_time = ((commit.get("status") or {}).get("context") or {}).get(
        "createdAt"
    )
    check_suites = commit.get("checkSuites") or {}
    suites = check_suites.get("nodes") or []
    if (check_suites.get("totalCount") or 0) > len(suites):
        raise RuntimeError(
            f"{check_suites['totalCount']} check suites on the head {head_sha}, more than the {len(suites)} read"
        )
    now = datetime.now(timezone.utc)
    runs = []
    for suite in suites:
        run = suite.get("workflowRun")
        if (
            not run
            or run["event"] != "pull_request"
            or (run["workflow"] or {}).get("name") != PR_WORKFLOW_NAME
        ):
            continue
        jobs = (suite.get("checkRuns") or {}).get("nodes") or []
        if not jobs or not jobs[0]:
            active = _parse_time(run["createdAt"])
        elif jobs[0].get("completedAt"):
            # The end of the last job posts the statuses of the head.
            active = max(
                _parse_time(t)
                for t in (jobs[0]["completedAt"], jobs[0].get("startedAt"))
                if t
            )
        else:
            # A job of this run is queued or running now.
            active = now
        runs.append((active, _parse_time(run["createdAt"]), run))
    if not runs:
        return head_sha, None, None, mergeable_check_time
    # A run created before the limit that ran after it (a re-run, or a run that ended after the
    # limit) tested the old merge, and its end may have posted the `Mergeable Check` of the head.
    limit = now - timedelta(days=MAX_PR_CI_AGE_DAYS)
    rerun = next((r for active, created, r in runs if created < limit <= active), None)
    # The run that ran last posted the statuses of the head. It is not always the newest one:
    # `can be tested` re-runs the first run of a head.
    return (
        head_sha,
        max(runs, key=lambda r: (r[0], r[1]))[2],
        rerun,
        mergeable_check_time,
    )


def check(pr_number, repo):
    if not pr_number or pr_number <= 0:
        print(f"ERROR: unknown pull request number: {pr_number}")
        return False

    head_sha, run, rerun, mergeable_check_time = last_pr_run(pr_number, repo)
    if run is None:
        print(
            f"ERROR: No CI run found on the head {head_sha} of PR #{pr_number}. "
            f"Push a commit or merge master to run CI, then add it to the merge queue again."
        )
        return False

    # The creation time, not the start of the latest attempt: a re-run tests the
    # same merge commit with the same jobs as the original run.
    age = datetime.now(timezone.utc) - _parse_time(run["createdAt"])
    age_days = age.total_seconds() / 86400
    if age > timedelta(days=MAX_PR_CI_AGE_DAYS):
        print(
            f"ERROR: The CI run that ran last on the head {head_sha} of PR #{pr_number} "
            f"({run['url']}) was created {age_days:.1f} days ago, more than "
            f"{MAX_PR_CI_AGE_DAYS} days. It tested the pull request merged with the master "
            f"of that day, without the checks added since. Merge master into the pull "
            f"request to run CI again (a re-run of the old run tests the old merge), then "
            f"add it to the merge queue again."
        )
        return False

    if rerun:
        rerun_days = (
            datetime.now(timezone.utc) - _parse_time(rerun["createdAt"])
        ).total_seconds() / 86400
        print(
            f"ERROR: The CI run {rerun['url']} on the head {head_sha} of PR #{pr_number} was created "
            f"{rerun_days:.1f} days ago and ran in the last {MAX_PR_CI_AGE_DAYS} days. Such a run "
            f"tests the old merge, and its end may have posted the `{MERGEABLE_CHECK_STATUS}` status. "
            f"Merge master into the pull request to run CI again, then add it to the merge queue again."
        )
        return False

    # A new run does not reset `Mergeable Check`, only its end posts it: after a reopen, the status that let
    # the PR into the queue can still be the one of an older run.
    if mergeable_check_time:
        status_age = datetime.now(timezone.utc) - _parse_time(mergeable_check_time)
        if status_age > timedelta(days=MAX_PR_CI_AGE_DAYS):
            print(
                f"ERROR: The `{MERGEABLE_CHECK_STATUS}` status on the head {head_sha} of PR #{pr_number} was "
                f"posted {status_age.total_seconds() / 86400:.1f} days ago, before the CI run {run['url']} "
                f"(created {age_days:.1f} days ago) finished. Wait for that run to finish, or re-run it if it "
                f"was cancelled, then add the pull request to the merge queue again."
            )
            return False

    print(
        f"The CI run that ran last on the head {head_sha} of PR #{pr_number} ({run['url']}) "
        f"was created {age_days:.1f} days ago, within {MAX_PR_CI_AGE_DAYS} days"
    )
    return True


if __name__ == "__main__":
    try:
        info = Info()
        if not check(info.linked_pr_number, info.repo_name):
            sys.exit(1)
    except Exception:
        traceback.print_exc()
        sys.exit(1)
