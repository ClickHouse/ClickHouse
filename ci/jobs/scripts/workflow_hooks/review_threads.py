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
comment: the hash of the change (`Info.change_diff_hash`) and the gate verdict.
`filter_job.should_skip_job` reads it (`fetch_review_state`) to skip the whole job
when the exact change was already reviewed with no blocking findings, and the job
reads it to skip the expensive model pass and only re-evaluate the live threads when
the change is unchanged. This module provides those primitives (thread counting and
the review state read); the change hash is `Info.change_diff_hash`.
"""

import json
import re

from ci.jobs.scripts.workflow_hooks.pr_labels_and_category import Labels
from ci.praktika.gh import GH

# The app that posts the AI review, per repository (lowercase keys). The public login is also in
# `.github/workflows/rerun_on_review_threads.yml`, which runs only in the public repository.
_AI_REVIEW_BOT_LOGINS = {
    "clickhouse/clickhouse": "clickhouse-gh",
    "clickhouse/clickhouse-private": "clickhouse-cloud-ci",
}


def ai_review_bot_login(repo) -> str:
    """The review app's GraphQL `author.login` in `repo` (no `[bot]` suffix). Raises for an unknown repo."""
    login = _AI_REVIEW_BOT_LOGINS.get(repo.lower())
    if login is None:
        raise RuntimeError(f"No AI review app is known for the repository {repo}")
    return login


def ai_review_bot_rest_login(repo) -> str:
    """The review app's REST login and GraphQL `resolvedBy.login` in `repo`: `<slug>[bot]`.
    Match it together with `type == "Bot"` so a user's comment cannot impersonate the app."""
    return f"{ai_review_bot_login(repo)}[bot]"

# The `post_updateable_comment` tag of the AI review section. It lives in praktika's
# combined report comment; `native_jobs.py` reserves it with `None` (preserve) so the
# review the `Code Review` job writes there survives each config re-run.
REVIEW_COMMENT_TAG = "review"

# Verdicts recorded in the review-state marker (see `fetch_review_state`).
REVIEW_STATE_GREEN = "green"
REVIEW_STATE_BLOCKED = "blocked"
# The hidden marker the `Code Review` job embeds in its review comment: the hash of the
# change it reviewed and the gate verdict. `filter_job.should_skip_job` and the job read
# it (via `fetch_review_state`) to tell whether this exact change was already reviewed.
REVIEW_STATE_MARKER_RE = re.compile(r"code-review-state:\s*hash=(\S+)\s+verdict=(\S+)")


def review_state_marker(diff_hash, verdict):
    return f"<!-- code-review-state: hash={diff_hash} verdict={verdict} -->"


# Only blocking threads hold the gate. A thread is informational when its first
# comment starts with a non-blocking severity tag, such as the `[P2]` or `[Major]`
# that the AI review puts on its findings (see `.claude/skills/review/SKILL.md`:
# only blockers must be fixed before merge). Every other AI generated thread blocks.
# Also hard-coded in .github/workflows/rerun_on_review_threads.yml - keep them in sync.
NON_BLOCKING_THREAD_PATTERN = re.compile(
    r"^\s*(<!--\s*\[(P2|P3|Major|Minor|Nit)\]\s*-->|\[(P2|P3|Major|Minor|Nit)\]|Nit:)", re.IGNORECASE
)


def is_blocking_review_thread(thread, bot_login) -> bool:
    """Whether an unresolved review thread must be resolved before full CI and merge.
    `bot_login` comes from `ai_review_bot_login`."""
    if thread["isResolved"]:
        return False
    first = (thread.get("comments", {}).get("nodes") or [{}])[0]
    if (first.get("author") or {}).get("login") != bot_login:
        return False
    return not NON_BLOCKING_THREAD_PATTERN.match(first.get("body") or "")


def get_unresolved_review_threads_count(pr, repo) -> int:
    """The number of unresolved blocking review threads on the PR (see
    `is_blocking_review_thread`). Raises on API failure."""
    bot_login = ai_review_bot_login(repo)
    threads = GH.list_pr_review_threads(pr=pr, repo=repo)
    return sum(1 for thread in threads if is_blocking_review_thread(thread, bot_login))


def review_threads_gate_bypassed(labels) -> bool:
    """Whether a label bypasses the unresolved-review-threads gate."""
    return Labels.IGNORE_UNRESOLVED_THREADS in labels


def fetch_review_state(info):
    """(diff_hash, verdict) from the review comment's state marker, or None if there
    is none. Raises on API failure.

    Only a marker in a comment authored by the review app itself is read (an exact
    `Bot` whose login is the app's `<slug>[bot]`), so a planted comment cannot forge
    a review state and skip the review or flip the gate.
    """
    out = GH.get_output_with_retries(
        f"gh api repos/{info.repo_name}/issues/{info.pr_number}/comments --paginate "
        f'--jq \'.[] | select(.user.type == "Bot" and .user.login == "{ai_review_bot_rest_login(info.repo_name)}") | .body\'',
        verbose=True,
        strict=True,
    )
    match = REVIEW_STATE_MARKER_RE.search(out)
    if not match:
        return None
    return match.group(1), match.group(2)


# The body of the `:review:` section inside praktika's combined report comment, so the
# `review_state.py` pre-hook can mark it pending while keeping its content.
_REVIEW_SECTION_RE = re.compile(
    r"<!-- CI automatic comment start :review: -->\n?(.*?)\n?<!-- CI automatic comment end :review: -->",
    re.DOTALL,
)


def fetch_review_section(info):
    """The current body of the review section (between its tags) in the app's comment,
    or None if there is no review yet. Raises on API failure."""
    out = GH.get_output_with_retries(
        f"gh api repos/{info.repo_name}/issues/{info.pr_number}/comments --paginate "
        f'--jq \'.[] | select(.user.type == "Bot" and .user.login == "{ai_review_bot_rest_login(info.repo_name)}") | .body\'',
        verbose=True,
        strict=True,
    )
    match = _REVIEW_SECTION_RE.search(out)
    if not match:
        return None
    section = match.group(1).strip()
    return section or None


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
