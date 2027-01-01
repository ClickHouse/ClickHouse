import json
import os
import re
import traceback
from pathlib import Path

from praktika.info import Info
from praktika.utils import Shell

SYNC_REPO = "ClickHouse/clickhouse-private"

# Matches only the force-merge commit the merge queue creates for each PR, e.g.
#   Merge pull request #77106 from XXXX
# Anchored at the start so it does NOT match subjects that merely contain the
# phrase, such as a Revert (`Revert "Merge pull request #12345 from ..."`) or a
# cherry-picked merge commit.
MERGE_COMMIT_RE = re.compile(r"^Merge pull request #(\d+)")


def _pushed_commit_subjects():
    """Subject line of every commit introduced by this push, oldest first.

    Returns the list of subjects, or ``None`` when the source that should carry
    them could not be read (a real retrieval failure, surfaced as a warning). An
    empty list means the push introduced no commits we can see.

    The same data has two sources depending on the engine:

      * GitHub Actions — the push event payload (``GITHUB_EVENT_PATH``) lists the
        whole batch under ``commits``.
      * Native Praktika engine — there is no ``GITHUB_EVENT_PATH``; reconstruct the
        ``before..head`` range from the GitHub compare API (``gh`` is authenticated
        on the runner). ``before`` is the branch head before the push
        (``_Environment.PUSH_BEFORE_SHA``). ``message | split("\\n")[0]`` keeps only
        the subject, matching the event-payload path where ``MERGE_COMMIT_RE`` is
        anchored at the start of each commit message.
    """
    event_file_path = os.getenv("GITHUB_EVENT_PATH", "")
    if event_file_path and Path(event_file_path).is_file():
        with open(event_file_path, "r", encoding="utf-8") as f:
            github_event = json.load(f)
        return [c.get("message", "").split("\n", 1)[0] for c in github_event.get("commits", [])]

    # Native engine: no GITHUB_EVENT_PATH. Reconstruct the pushed commits via the
    # compare API. On a fast-forward push to a branch `before` is an ancestor of
    # `head`, so `before...head` returns exactly the pushed commits, oldest first.
    info = Info()
    before = (info.env.PUSH_BEFORE_SHA or "").strip()
    head = (info.sha or "").strip()
    repo = info.repo_name
    # The first push to a branch has an all-zero `before` (no ancestor to diff):
    # nothing to sync, so treat it as an empty push rather than an error.
    if not before or set(before) <= {"0"} or not head or not repo:
        return []

    raw = Shell.get_output(
        f"gh api repos/{repo}/compare/{before}...{head} "
        f"--jq '.commits[].commit.message | split(\"\\n\")[0]'",
        verbose=True,
        retries=5,
    )
    if not raw:
        msg = (
            f"Failed to list pushed commits for {before}...{head} via the compare "
            "API - skipping Sync PR merge"
        )
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return None
    return raw.splitlines()


def get_linked_pr_numbers():
    """
    Extract linked PR numbers from the commits this push introduced.

    The merge queue can merge several PRs in a single batch, so a single push to
    master may contain multiple merge commits, each corresponding to a different
    upstream PR (and therefore a different Sync PR). The push event payload lists
    every commit in the batch under "commits" (oldest first, head commit last),
    so it is a reliable source for all of them - unlike the head commit message
    or local git state, which only reflect the latest PR.

    The merge commits are NOT contiguous at the tip of the push: GitHub orders
    "commits" in topological order, and each merge-queue merge commit has the
    previous merge commit as its first parent and the PR branch tip as its second
    parent, so every PR's own constituent commits are interleaved right before
    that PR's merge commit. Walking back from the head and stopping at the first
    non-merge commit would therefore only ever see the last PR in the batch. So
    scan the whole "commits" array instead and collect every merge-queue merge
    commit. MERGE_COMMIT_RE is anchored at the start, so it still excludes a
    Revert of an old merge commit (`Revert "Merge pull request #..."`).

    Iterating "commits" in its natural (oldest-first) order yields the PR numbers
    oldest-to-newest (public batch merge order), so the Sync PRs are replayed into
    the private repo in the same order they were merged into public master.
    """
    subjects = _pushed_commit_subjects()
    if subjects is None:
        return []

    pr_numbers = []
    for subject in subjects:
        match = MERGE_COMMIT_RE.match(subject)
        if not match:
            continue
        pr_number = int(match.group(1))
        if pr_number not in pr_numbers:
            pr_numbers.append(pr_number)
    return pr_numbers


def merge_sync_pr(linked_pr_number):
    # Keep the full JSON array (do not extract with --jq): `gh pr list` exits 0
    # with an empty result when nothing matches, and returning "[]" lets us tell
    # "no open Sync PR" (a quiet no-op) apart from a genuine retrieval failure
    # (empty stdout after retries).
    raw = Shell.get_output(
        f"gh pr list --state open --head sync-upstream/pr/{linked_pr_number} --repo {SYNC_REPO} --json number",
        verbose=True,
        retries=5,
    )
    if not raw:
        msg = f"Failed to retrieve Sync PR list for pr {linked_pr_number} after retries - skipping merge"
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return

    try:
        sync_pr_numbers = [pr["number"] for pr in json.loads(raw)]
    except (json.JSONDecodeError, KeyError, TypeError):
        msg = f"Failed to parse Sync PR list for pr {linked_pr_number}: {raw!r}"
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return

    if len(sync_pr_numbers) == 0:
        # Expected on reruns (Sync PR already merged) or before the Sync PR is
        # created - not a problem, so keep it quiet.
        print(f"No open Sync PR found for pr {linked_pr_number} - nothing to merge")
        return

    if len(sync_pr_numbers) > 1:
        msg = f"Expected at most one open Sync PR for branch sync-upstream/pr/{linked_pr_number}, found {len(sync_pr_numbers)}: {sync_pr_numbers} - skipping merge"
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return

    sync_pr_number = sync_pr_numbers[0]

    if not Shell.check(f"gh pr ready {sync_pr_number} --repo {SYNC_REPO}", verbose=True, retries=5):
        msg = f"Failed to set Sync PR {sync_pr_number} as ready"
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return

    if not Shell.check(
        f"gh pr merge {sync_pr_number} --repo {SYNC_REPO} --merge",
        verbose=True,
        retries=5,
    ):
        msg = f"Failed to merge Sync PR {sync_pr_number}"
        print(f"WARNING: {msg}")
        Info().add_workflow_warning(msg)
        return

    print(f"Sync PR {sync_pr_number} merged (for pr {linked_pr_number})")


def check():
    linked_pr_numbers = get_linked_pr_numbers()

    if not linked_pr_numbers:
        # Expected no-op for any push whose tip is not a merge-queue merge commit
        # (e.g. direct automation commits to master) - nothing to sync. Genuine
        # payload-read failures are already reported inside get_linked_pr_numbers.
        print("No linked PR numbers found in the push event - nothing to sync")
        return

    print(f"Found linked PR numbers to sync: {linked_pr_numbers}")
    for linked_pr_number in linked_pr_numbers:
        merge_sync_pr(linked_pr_number)


if __name__ == "__main__":
    try:
        check()
    except Exception:
        traceback.print_exc()
