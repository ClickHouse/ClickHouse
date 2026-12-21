"""Fails the merge group of a pull request whose newest PR CI run on its head commit is
older than `MAX_PR_CI_AGE_DAYS`, or that has no PR CI run on its head commit, or whose
head's `Mergeable Check` status is older than that (a reopened PR keeps the status of its
earlier run).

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
          nodes { workflowRun { event createdAt url workflow { name } } }
        }
        status { context(name: $context) { createdAt } }
      }
    }
  }
}
"""


def _parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def newest_pr_run(pr_number, repo):
    """The head sha of the pull request, its newest PR workflow run on that sha
    (`None` if there is none), and when the `Mergeable Check` status of that sha was
    posted (`None` if it has none)."""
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
    suites = (commit.get("checkSuites") or {}).get("nodes") or []
    runs = [
        suite["workflowRun"]
        for suite in suites
        if suite.get("workflowRun")
        and suite["workflowRun"]["event"] == "pull_request"
        and (suite["workflowRun"]["workflow"] or {}).get("name") == PR_WORKFLOW_NAME
    ]
    if not runs:
        return head_sha, None, mergeable_check_time
    return (
        head_sha,
        max(runs, key=lambda run: _parse_time(run["createdAt"])),
        mergeable_check_time,
    )


def check(pr_number, repo):
    if not pr_number or pr_number <= 0:
        print(f"ERROR: unknown pull request number: {pr_number}")
        return False

    head_sha, run, mergeable_check_time = newest_pr_run(pr_number, repo)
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
            f"ERROR: The newest CI run on the head {head_sha} of PR #{pr_number} "
            f"({run['url']}) was created {age_days:.1f} days ago, more than "
            f"{MAX_PR_CI_AGE_DAYS} days. It tested the pull request merged with the master "
            f"of that day, without the checks added since. Merge master into the pull "
            f"request to run CI again (a re-run of the old run tests the old merge), then "
            f"add it to the merge queue again."
        )
        return False

    # A new run does not reset `Mergeable Check`, only its end posts it: after a reopen, the status that let
    # the PR into the queue can still be the one of an older run.
    if mergeable_check_time:
        status_age = datetime.now(timezone.utc) - _parse_time(mergeable_check_time)
        if status_age > timedelta(days=MAX_PR_CI_AGE_DAYS):
            print(
                f"ERROR: The `{MERGEABLE_CHECK_STATUS}` status on the head {head_sha} of PR #{pr_number} was "
                f"posted {status_age.total_seconds() / 86400:.1f} days ago, by a CI run older than the newest one "
                f"({run['url']}, created {age_days:.1f} days ago). Wait for the newest run to finish, then add "
                f"the pull request to the merge queue again."
            )
            return False

    print(
        f"The newest CI run on the head {head_sha} of PR #{pr_number} ({run['url']}) "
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
