#!/usr/bin/env python3
"""Add small test-only pull requests approved by the AI review to the merge queue.

The `Code Review` job (`ci/jobs/codex_review_job.py`) approves the head commit of a PR
as the `clickhouse-gh` app when its verdict is `✅ Approve`. The repository has no
auto-merge, and `enqueuePullRequest` is refused until the required checks of the PR
(`Mergeable Check`, `CH Inc sync`) pass, which happens long after the review. So this
script runs on a schedule and enqueues every open PR that, at the time of the run:
- targets the default branch, is not a draft and is not in the merge queue yet;
- has its head commit approved by the app (a dismissed approval does not count);
- has no `CHANGES_REQUESTED` review from anybody else;
- has at most `MAX_CHANGED_LINES` changed lines;
- does not change submodules;
- changes only test cases (see `is_test_case`);
- is ready to merge (`mergeStateStatus` is `CLEAN`, see `merge_state` about `UNKNOWN`).

Everything is evaluated for the current head commit, and the entry is created with
`expectedHeadOid`, so a later commit is never merged on an earlier approval: GitHub
removes a PR from the merge queue on a push, and the next run checks the new head.

Usage: `enqueue_reviewed_prs.py [--dry-run]`, from the repository root (for
`.gitmodules` and the unit test helpers), with `gh` authenticated.
"""

import argparse
import configparser
import json
import os
import re
import subprocess
import sys
import time

REPO = os.environ.get("GH_REPO", "ClickHouse/ClickHouse")
APP_LOGIN = "clickhouse-gh"
MAX_CHANGED_LINES = 100
# Do not flood the merge queue in one run; the rest wait for the next run.
MAX_ENQUEUES_PER_RUN = 10
# How many times, and how often, to read a merge state that is still `UNKNOWN`, see `merge_state`.
MERGE_STATE_ATTEMPTS = 5
MERGE_STATE_DELAY_SECONDS = 5

# Candidates: open PRs reviewed by the app whose head commit has all commit statuses green.
SEARCH = f"repo:{REPO} is:pr is:open -is:draft reviewed-by:app/{APP_LOGIN} status:success"

_SEARCH_QUERY = """
query($q: String!, $after: String) {
  search(type: ISSUE, query: $q, first: 25, after: $after) {
    issueCount
    pageInfo { hasNextPage endCursor }
    nodes {
      ... on PullRequest {
        number
        id
        isDraft
        headRefOid
        baseRefName
        additions
        deletions
        changedFiles
        mergeStateStatus
        isInMergeQueue
        repository { defaultBranchRef { name } }
        latestOpinionatedReviews(first: 20) {
          totalCount
          nodes { state author { __typename login } }
        }
      }
    }
  }
}
"""

_APPROVALS_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      reviews(states: [APPROVED], first: 100, after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes { author { __typename login } commit { oid } }
      }
    }
  }
}
"""

_MERGE_STATE_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) { mergeStateStatus }
  }
}
"""

_ENQUEUE_MUTATION = """
mutation($id: ID!, $head: GitObjectID!) {
  enqueuePullRequest(input: {pullRequestId: $id, expectedHeadOid: $head}) {
    mergeQueueEntry { position }
  }
}
"""

# Test cases with their own files: a numbered stateless test, an integration test module,
# a performance test and a unit test source. Shared parts of the test harness are not test
# cases: `tests/queries/shell_config.sh`, `add-test`, shared data and helpers of stateless
# tests, `tests/performance/scripts/`, `tests/integration/helpers/` and the like.
_TEST_CASE_PATHS = re.compile(
    r"tests/queries/0_stateless/[0-9]+[_-][^/]+"
    r"|tests/integration/test_[^/]+/.+"
    r"|tests/performance/[^/]+\.xml"
    r"|src/(?:[^/]+/)*tests/gtest_[^/]+\.cpp"
)


def gh(args, input_data=None):
    """Run `gh` and return its stdout, retrying transient failures. Raises on persistent failure."""
    for attempt in range(1, 4):
        res = subprocess.run(["gh", *args], input=input_data, capture_output=True, text=True)
        if res.returncode == 0:
            return res.stdout
        if attempt == 3:
            raise RuntimeError(f"gh {args[:2]} failed: {res.stderr.strip()}")
        time.sleep(10 * attempt)


def graphql(query, **variables):
    args = ["api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        if value is None:
            continue
        args += ["-F" if isinstance(value, int) else "-f", f"{key}={value}"]
    data = json.loads(gh(args))
    if data.get("errors"):
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data["data"]


def is_app(actor):
    return bool(actor) and actor.get("__typename") == "Bot" and actor.get("login") == APP_LOGIN


def submodule_paths():
    config = configparser.ConfigParser()
    with open(".gitmodules", encoding="utf-8") as f:
        config.read_file(f)
    return [config[s]["path"] for s in config.sections() if "path" in config[s]]


def is_test_case(path):
    """A file of a test case. A unit test source that has a header next to it is a helper
    shared by other tests (`gtest_global_context.cpp`), as is `gtest_main.cpp`."""
    if not _TEST_CASE_PATHS.fullmatch(path):
        return False
    if path.startswith("src/"):
        return not path.endswith("/gtest_main.cpp") and not os.path.exists(path[: -len(".cpp")] + ".h")
    return True


def cheap_blockers(pr):
    """Reasons from the search result alone, before the per-PR requests."""
    blockers = []
    if pr["isDraft"]:
        blockers.append("draft")
    if pr["isInMergeQueue"]:
        blockers.append("already in the merge queue")
    if pr["baseRefName"] != pr["repository"]["defaultBranchRef"]["name"]:
        blockers.append(f"base branch {pr['baseRefName']}")
    changed_lines = pr["additions"] + pr["deletions"]
    if changed_lines > MAX_CHANGED_LINES:
        blockers.append(f"{changed_lines} changed lines")
    if pr["changedFiles"] > MAX_CHANGED_LINES:
        blockers.append(f"{pr['changedFiles']} changed files")
    reviews = pr["latestOpinionatedReviews"]
    if reviews["totalCount"] > len(reviews["nodes"]):
        blockers.append(f"{reviews['totalCount']} reviewers, too many to check")
    negative = sorted(
        (r.get("author") or {}).get("login", "<deleted user>")
        for r in reviews["nodes"]
        if r["state"] == "CHANGES_REQUESTED" and not is_app(r.get("author"))
    )
    if negative:
        blockers.append(f"changes requested by {', '.join(negative)}")
    # `UNKNOWN` is not a verdict: `merge_state` reads it again for a PR that passes the other checks.
    if pr["mergeStateStatus"] not in ("CLEAN", "UNKNOWN"):
        blockers.append(f"merge state {pr['mergeStateStatus']}")
    return blockers


def merge_state(pr):
    """The merge state of the PR, read again while it is `UNKNOWN`.

    GitHub computes the merge state in the background after the PR or its base branch has
    changed, and answers `UNKNOWN` until it is done. Every commit in the base branch resets
    it for all open PRs, so the search returns `UNKNOWN` for almost every candidate when
    the base branch has moved since the previous run. The first read of a single PR
    usually returns `UNKNOWN` as well, even a minute after the search, and the next one,
    a few seconds later, returns the state.

    The state stays `UNKNOWN` for a PR that is in the merge queue or is already merged
    (the search index lags behind), and such a PR is skipped."""
    owner, name = REPO.split("/")
    state = pr["mergeStateStatus"]
    for attempt in range(MERGE_STATE_ATTEMPTS):
        if state != "UNKNOWN":
            break
        if attempt:
            time.sleep(MERGE_STATE_DELAY_SECONDS)
        data = graphql(_MERGE_STATE_QUERY, owner=owner, name=name, number=pr["number"])
        state = data["repository"]["pullRequest"]["mergeStateStatus"]
    return state


def head_approved_by_app(pr):
    owner, name = REPO.split("/")
    after = None
    while True:
        reviews = graphql(_APPROVALS_QUERY, owner=owner, name=name, number=pr["number"], after=after)
        reviews = reviews["repository"]["pullRequest"]["reviews"]
        if any(
            is_app(r.get("author")) and (r.get("commit") or {}).get("oid") == pr["headRefOid"]
            for r in reviews["nodes"]
        ):
            return True
        if not reviews["pageInfo"]["hasNextPage"]:
            return False
        after = reviews["pageInfo"]["endCursor"]


def file_blockers(pr, submodules):
    files = json.loads(
        "[" + ",".join(
            page
            for page in gh(["api", f"repos/{REPO}/pulls/{pr['number']}/files?per_page=100", "--paginate", "--jq", ".[]"]).splitlines()
            if page.strip()
        ) + "]"
    )
    if len(files) != pr["changedFiles"]:
        return [f"the files API lists {len(files)} files instead of {pr['changedFiles']}"]
    paths = set()
    for f in files:
        paths.add(f["filename"])
        if f.get("previous_filename"):
            paths.add(f["previous_filename"])
    blockers = []
    for path in sorted(paths):
        if path == ".gitmodules" or any(path == s or path.startswith(s + "/") for s in submodules):
            blockers.append(f"`{path}` is a submodule change")
        elif not is_test_case(path):
            blockers.append(f"`{path}` is not a test case")
    return blockers


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="only print what would be enqueued")
    args = parser.parse_args()

    submodules = submodule_paths()
    candidates = []
    after = None
    while True:
        search = graphql(_SEARCH_QUERY, q=SEARCH, after=after)["search"]
        candidates += [n for n in search["nodes"] if n]
        if not search["pageInfo"]["hasNextPage"]:
            break
        after = search["pageInfo"]["endCursor"]
    if search["issueCount"] > len(candidates):
        # The search API returns at most 1000 results; the rest is seen by later runs as PRs merge.
        print(f"WARNING: the search found {search['issueCount']} PRs but returned {len(candidates)}")
    print(f"{len(candidates)} candidate PRs")

    enqueued = 0
    failures = []
    for pr in sorted(candidates, key=lambda p: p["number"]):
        if enqueued >= MAX_ENQUEUES_PER_RUN:
            print(f"Enqueued {enqueued} PRs, the limit of one run")
            break
        blockers = cheap_blockers(pr)
        if not blockers and not head_approved_by_app(pr):
            blockers.append(f"head {pr['headRefOid'][:12]} is not approved by {APP_LOGIN}")
        if not blockers:
            blockers = file_blockers(pr, submodules)
        if not blockers:
            # The last check, so that only the PRs that are about to be enqueued wait for it.
            state = merge_state(pr)
            if state != "CLEAN":
                blockers.append(f"merge state {state}")
        if blockers:
            # Most candidates are large; print the details only for the small ones.
            if pr["additions"] + pr["deletions"] <= MAX_CHANGED_LINES:
                print(f"#{pr['number']}: skip: {'; '.join(blockers)}")
            continue

        print(f"#{pr['number']}: enqueue head {pr['headRefOid']}")
        if args.dry_run:
            enqueued += 1
            continue
        try:
            graphql(_ENQUEUE_MUTATION, id=pr["id"], head=pr["headRefOid"])
            enqueued += 1
        except RuntimeError as e:
            # A push or a status change since the search; the next run sees the new state.
            print(f"ERROR: #{pr['number']}: {e}")
            failures.append(pr["number"])

    print(f"Enqueued {enqueued} PRs{' (dry run)' if args.dry_run else ''}")
    if failures:
        print(f"Failed to enqueue: {failures}")
        sys.exit(1)


if __name__ == "__main__":
    main()
