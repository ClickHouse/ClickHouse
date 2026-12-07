"""Helpers for the unresolved-review-threads CI gate
(https://github.com/ClickHouse/ClickHouse/issues/114724).

When a PR has unresolved blocking review threads, the full test suite is a
waste: the code is going to change again once the review comments are
addressed. Only the findings of the AI review hold the gate. A human reviewer
blocks the merge with "Request changes" instead.

The gate lives in the `Code Review` job (`ci/jobs/codex_review_job.py`): the job
turns red while blocking threads are unresolved, and the expensive jobs
`run_after` it (`ci/workflows/pull_request.py`), so a red review drops them (and
with them the merge). `.github/workflows/rerun_on_review_threads.yml` re-runs the
pipeline once the threads are resolved.

The job records what it reviewed in a hidden marker in its (standalone) review
comment: the hash of the change (`change_diff_hash`) and the gate verdict. The
`review_state.py` pre-hook caches these in kv data, so `filter_job.should_skip_job`
skips the whole job when the exact change was already reviewed with no blocking
findings, and the job skips the expensive model pass and only re-evaluates the live
threads when the change is unchanged - neither making an extra API call. This module
provides those primitives (thread counting, the diff hash and the marker read).
"""

import hashlib
import json
import re

from ci.jobs.scripts.workflow_hooks.pr_labels_and_category import Labels
from ci.praktika.gh import GH

AI_REVIEW_BOT_LOGIN = "clickhouse-gh"
# The app's REST login (issue comments, reviews): `<slug>[bot]`. The `[bot]`
# brackets cannot be part of a user login and `type == "Bot"` excludes user
# accounts, so matching both is what keeps a planted comment from impersonating
# the review app. In GraphQL (`is_blocking_review_thread`) a Bot's login has no
# suffix, so the plain `AI_REVIEW_BOT_LOGIN` is used there.
AI_REVIEW_BOT_REST_LOGIN = f"{AI_REVIEW_BOT_LOGIN}[bot]"

# The `post_updateable_comment` tag of the standalone AI review summary comment.
# `native_jobs.py` deliberately does not reserve this tag in its combined report
# comment, so the review is its own comment and the config run never resets it.
REVIEW_COMMENT_TAG = "review"

# Verdicts recorded in the review-state marker (see `fetch_review_state`).
REVIEW_STATE_GREEN = "green"
REVIEW_STATE_BLOCKED = "blocked"
# The hidden marker the `Code Review` job embeds in its review comment: the hash of
# the change it reviewed and the gate verdict. The `review_state.py` pre-hook reads
# it, and `filter_job.should_skip_job` and the job read the parsed values from kv to
# tell whether this exact change was already reviewed.
REVIEW_STATE_MARKER_RE = re.compile(r"code-review-state:\s*hash=(\S+)\s+verdict=(\S+)")

# kv data keys the `review_state.py` pre-hook writes (config time) so that
# `filter_job` and the `Code Review` job need no extra GitHub API calls: the hash of
# the current change, and the recorded [hash, verdict] (or None).
KV_CHANGE_DIFF_HASH = "change_diff_hash"
KV_REVIEW_STATE = "review_state"


def review_state_marker(diff_hash, verdict):
    return f"<!-- code-review-state: hash={diff_hash} verdict={verdict} -->"


# Only blocking threads hold the gate. A thread is informational when its first
# comment starts with a non-blocking severity tag, such as the `[P2]` or `[Major]`
# that the AI review puts on its findings (see `.claude/skills/review/SKILL.md`:
# only blockers must be fixed before merge). Every other AI generated thread blocks.
# Also hard-coded in .github/workflows/rerun_on_review_threads.yml - keep them in sync.
NON_BLOCKING_THREAD_PATTERN = re.compile(r"^\s*(\[(P2|P3|Major|Minor|Nit)\]|Nit:)", re.IGNORECASE)


def is_blocking_review_thread(thread) -> bool:
    """Whether an unresolved review thread must be resolved before full CI and merge."""
    if thread["isResolved"]:
        return False
    first = (thread.get("comments", {}).get("nodes") or [{}])[0]
    if (first.get("author") or {}).get("login") != AI_REVIEW_BOT_LOGIN:
        return False
    return not NON_BLOCKING_THREAD_PATTERN.match(first.get("body") or "")


def get_unresolved_review_threads_count(pr, repo) -> int:
    """The number of unresolved blocking review threads on the PR (see
    `is_blocking_review_thread`). Raises on API failure."""
    threads = GH.list_pr_review_threads(pr=pr, repo=repo)
    return sum(1 for thread in threads if is_blocking_review_thread(thread))


def review_threads_gate_bypassed(labels) -> bool:
    """Whether a label bypasses the unresolved-review-threads gate."""
    return Labels.IGNORE_UNRESOLVED_THREADS in labels


def change_diff_hash(info):
    """A stable hash of the PR's code change, or None if the diff is not available.

    Keyed on the merge-base..head unified diff the Config Workflow stored
    (`Info.get_change_diff`): commit messages, dates and SHAs are not part of a
    diff, and the content-derived `index <blob>..<blob>` lines are stripped, so the
    hash identifies the change itself. An empty merge or a rebase that does not
    touch the change produces the same diff and the same hash; a change to the code
    or its context produces a different one. This is how the gate tells whether this
    exact change was already reviewed, without depending on the commit SHA.
    """
    change_diff = info.get_change_diff()
    if not change_diff or not change_diff.get("diff"):
        return None
    code = "\n".join(
        line
        for line in change_diff["diff"].splitlines()
        if not line.startswith("index ")
    )
    return hashlib.sha256(code.encode("utf-8")).hexdigest()[:16]


def fetch_review_state(info):
    """(diff_hash, verdict) from the review comment's state marker, or None if there
    is none. Raises on API failure.

    Only a marker in a comment authored by the review app itself is read (an exact
    `Bot` whose login is the app's `<slug>[bot]`), so a planted comment cannot forge
    a review state and skip the review or flip the gate.
    """
    out = GH.get_output_with_retries(
        f"gh api repos/{info.repo_name}/issues/{info.pr_number}/comments --paginate "
        f'--jq \'.[] | select(.user.type == "Bot" and .user.login == "{AI_REVIEW_BOT_REST_LOGIN}") | .body\'',
        verbose=True,
        strict=True,
    )
    match = REVIEW_STATE_MARKER_RE.search(out)
    if not match:
        return None
    return match.group(1), match.group(2)


def fetch_live_labels(info):
    """The live label set of the PR. Raises on API failure.

    The labels are fetched fresh instead of using `info.pr_labels`: the event
    payload is stale on job re-runs (see the same pattern in `trusted.py`), and
    re-running CI after adding `ignore-unresolved-threads` is exactly how the
    label is meant to be used. The fetch is strict on purpose - a helper like
    `GH.get_pr_title_body_labels` degrades an API failure into an empty label
    list, which would silently drop the override.
    """
    output = GH.get_output_with_retries(
        f"gh pr view {info.pr_number} --repo {info.repo_name} --json labels",
        verbose=True,
        strict=True,
    )
    return [label["name"] for label in json.loads(output)["labels"]]
