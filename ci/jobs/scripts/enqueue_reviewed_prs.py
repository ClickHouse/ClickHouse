#!/usr/bin/env python3
"""Add AI-approved test and documentation pull requests to the merge queue.

The `Code Review` job (`ci/jobs/codex_review_job.py`) approves the head commit of a PR
as the `clickhouse-gh` app when its verdict is `✅ Approve`. The repository has no
auto-merge, and `enqueuePullRequest` is refused until the required checks of the PR
(`Mergeable Check`, `CH Inc sync`) pass, which happens long after the review. This
script runs on a schedule and enqueues open PRs that meet all of these conditions.

- The PR targets the default branch, is not a draft and is not in the merge queue yet.
- The head commit has green checks and an active approval from the app.
- No reviewer has an outstanding `CHANGES_REQUESTED` review.
- No submodule changes.
- The PR changes only test cases (at most `MAX_CHANGED_LINES` lines and files)
  or a ClickHouse member changes only documentation (see `is_documentation`).
- The merge state is `CLEAN` (see `merge_blockers` about `UNKNOWN`).

The open PRs are listed from the repository, not found by the search. The search evaluates
`status:success` against an index that misses changes of commit statuses: most PRs whose
last statuses were `Mergeable Check` and `PR`, posted two seconds apart at the end of the
CI run, stayed out of its results for days after they became green (one was found right
after a person approved it).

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
# How many PRs to read the head state of in one request, see `read_head_states`.
HEAD_STATES_PER_REQUEST = 20
# How many times, and how often, to read a merge state that is still `UNKNOWN`, see `merge_blockers`.
MERGE_STATE_ATTEMPTS = 5
MERGE_STATE_DELAY_SECONDS = 5

# All open PRs, in the order of creation, which does not change while the pages are read.
# Only the fields that are quick to read for every open PR: the state of the checks and
# the merge state are read later, for the few PRs that pass the checks on these fields.
_OPEN_PRS_QUERY = """
query($owner: String!, $name: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 100, after: $after, orderBy: {field: CREATED_AT, direction: ASC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number
        id
        authorAssociation
        isDraft
        headRefOid
        baseRefName
        additions
        deletions
        changedFiles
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

# `statusCheckRollup` is the state of the checks and commit statuses of the head commit.
# The approval of the head commit is among the last approvals.
_HEAD_STATE_FIELDS = """
statusCheckRollup { state }
files(first: 100) { nodes { path } }
reviews(states: [APPROVED], last: 100) {
  nodes { author { __typename login } commit { oid } }
}
"""

_MERGE_STATE_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      mergeStateStatus
      latestOpinionatedReviews(first: 20) {
        totalCount
        nodes { state author { __typename login } }
      }
    }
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


def is_documentation(path):
    """Pages, navigation and media under `docs/`. The tree also contains scripts and site code."""
    if not path.startswith("docs/") or path.endswith("/AGENTS.md"):
        return False
    return path.endswith(
        (".md", ".mdx", "/docs.json", "/navigation.json", ".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg", ".ico", ".excalidraw", ".mmd", ".mp4")
    )


def within_test_limits(pr):
    return pr["additions"] + pr["deletions"] <= MAX_CHANGED_LINES and pr["changedFiles"] <= MAX_CHANGED_LINES


def open_prs():
    owner, name = REPO.split("/")
    prs = []
    after = None
    while True:
        page = graphql(_OPEN_PRS_QUERY, owner=owner, name=name, after=after)["repository"]["pullRequests"]
        prs += [n for n in page["nodes"] if n]
        if not page["pageInfo"]["hasNextPage"]:
            return prs
        after = page["pageInfo"]["endCursor"]


def is_candidate(pr):
    """A PR whose latest review of the app with a verdict is an approval. The app either
    approves or dismisses its approvals (`ci/jobs/codex_review_job.py`), so the head of
    any other PR is not approved."""
    reviews = pr["latestOpinionatedReviews"]
    if reviews["totalCount"] > len(reviews["nodes"]):
        # The review of the app can be among the unlisted ones; `cheap_blockers` reports the PR.
        return True
    return any(r["state"] == "APPROVED" and is_app(r.get("author")) for r in reviews["nodes"])


def cheap_blockers(pr):
    """Reasons from the list of open PRs alone, before the per-PR requests."""
    blockers = []
    if pr["isDraft"]:
        blockers.append("draft")
    if pr["isInMergeQueue"]:
        blockers.append("already in the merge queue")
    if pr["baseRefName"] != pr["repository"]["defaultBranchRef"]["name"]:
        blockers.append(f"base branch {pr['baseRefName']}")
    # A larger PR can still qualify if a member changed only documentation.
    if pr["authorAssociation"] != "MEMBER" and not within_test_limits(pr):
        blockers.append("too large for a test-only PR")
    return blockers + review_blockers(pr)


def review_blockers(pr):
    blockers = []
    reviews = pr["latestOpinionatedReviews"]
    if reviews["totalCount"] > len(reviews["nodes"]):
        blockers.append(f"{reviews['totalCount']} reviewers, too many to check")
    negative = sorted(
        (r.get("author") or {}).get("login", "<deleted user>")
        for r in reviews["nodes"]
        if r["state"] == "CHANGES_REQUESTED"
    )
    if negative:
        blockers.append(f"changes requested by {', '.join(negative)}")
    return blockers


def merge_blockers(pr):
    """The merge state of the PR, read again while it is `UNKNOWN`.

    GitHub computes the merge state in the background after the PR or its base branch has
    changed, and answers `UNKNOWN` until it is done. Every commit in the base branch resets
    it for all open PRs, so the first read of a PR usually returns `UNKNOWN` when the base
    branch has moved since the previous run, and the next one, a few seconds later,
    returns the state.

    The state stays `UNKNOWN` for a PR that is in the merge queue or is already merged
    (it can get there after the open PRs were listed), and such a PR is skipped."""
    owner, name = REPO.split("/")
    state = "UNKNOWN"
    for attempt in range(MERGE_STATE_ATTEMPTS):
        if attempt:
            time.sleep(MERGE_STATE_DELAY_SECONDS)
        data = graphql(_MERGE_STATE_QUERY, owner=owner, name=name, number=pr["number"])
        current = data["repository"]["pullRequest"]
        state = current["mergeStateStatus"]
        if state == "CLEAN":
            # Reviews can change without a push while we scan the open PRs.
            if not is_candidate(current):
                return ["AI approval withdrawn"]
            return review_blockers(current)
        if state != "UNKNOWN":
            break
    return [f"merge state {state}"]


def read_head_states(prs):
    """Add `_HEAD_STATE_FIELDS` to each of the PRs, several PRs in one request."""
    owner, name = REPO.split("/")
    for i in range(0, len(prs), HEAD_STATES_PER_REQUEST):
        batch = prs[i : i + HEAD_STATES_PER_REQUEST]
        fields = "\n".join(f"pr{pr['number']}: pullRequest(number: {pr['number']}) {{ {_HEAD_STATE_FIELDS} }}" for pr in batch)
        query = f"query($owner: String!, $name: String!) {{ repository(owner: $owner, name: $name) {{ {fields} }} }}"
        data = graphql(query, owner=owner, name=name)["repository"]
        for pr in batch:
            pr.update(data[f"pr{pr['number']}"])


def head_blockers(pr):
    blockers = []
    checks = (pr["statusCheckRollup"] or {}).get("state")
    if checks != "SUCCESS":
        blockers.append(f"checks are {checks}" if checks else "no checks")
    if not any(
        is_app(r.get("author")) and (r.get("commit") or {}).get("oid") == pr["headRefOid"]
        for r in pr["reviews"]["nodes"]
    ):
        blockers.append(f"head {pr['headRefOid'][:12]} is not approved by {APP_LOGIN}")
    return blockers


def path_blockers(pr, paths, submodules):
    if not paths:
        return ["no changed files"]
    for path in sorted(paths):
        if path == ".gitmodules" or any(path == s or path.startswith(s + "/") for s in submodules):
            return [f"`{path}` is a submodule change"]

    # Each rule must cover the whole diff, including both sides of renames.
    if all(is_documentation(path) for path in paths):
        return [] if pr["authorAssociation"] == "MEMBER" else ["documentation PR by a non-member"]
    if not within_test_limits(pr):
        return ["too large for a test-only PR"]
    return [f"`{path}` is not a test case" for path in sorted(paths) if not is_test_case(path)]


def file_blockers(pr, submodules):
    # Reject most PRs from the batched query before downloading large diffs.
    # GraphQL omits the old names of renamed files, so it cannot establish eligibility.
    blockers = path_blockers(pr, [f["path"] for f in (pr["files"] or {}).get("nodes", [])], submodules)
    if blockers:
        return blockers

    url = f"repos/{REPO}/pulls/{pr['number']}/files?per_page=100"
    output = gh(["api", url, "--paginate", "--jq", ".[] | {filename, previous_filename}"])
    files = [json.loads(line) for line in output.splitlines()]
    if len(files) != pr["changedFiles"]:
        return [f"the files API lists {len(files)} files instead of {pr['changedFiles']}"]
    paths = {f["filename"] for f in files}
    paths.update(f["previous_filename"] for f in files if f.get("previous_filename"))
    return path_blockers(pr, paths, submodules)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="only print what would be enqueued")
    args = parser.parse_args()

    submodules = submodule_paths()
    prs = open_prs()
    candidates = sorted((pr for pr in prs if is_candidate(pr)), key=lambda p: p["number"])
    print(f"{len(candidates)} candidate PRs of {len(prs)} open PRs")
    cheap = {pr["number"]: cheap_blockers(pr) for pr in candidates}
    read_head_states([pr for pr in candidates if not cheap[pr["number"]]])

    enqueued = 0
    failures = []
    for pr in candidates:
        if enqueued >= MAX_ENQUEUES_PER_RUN:
            print(f"Enqueued {enqueued} PRs, the limit of one run")
            break
        blockers = cheap[pr["number"]] or head_blockers(pr)
        if not blockers:
            blockers = file_blockers(pr, submodules)
        if not blockers:
            # The last check, so that only the PRs that are about to be enqueued wait for it.
            blockers = merge_blockers(pr)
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
            # A push or a status change since the PRs were listed; the next run sees the new state.
            print(f"ERROR: #{pr['number']}: {e}")
            failures.append(pr["number"])

    print(f"Enqueued {enqueued} PRs{' (dry run)' if args.dry_run else ''}")
    if failures:
        print(f"Failed to enqueue: {failures}")
        sys.exit(1)


if __name__ == "__main__":
    main()
