"""Config-time pre-hook: when the change has moved on since the last review, mark the
AI review section of the combined report comment as pending - a note that a new review
is coming and the review shown is for the previous change - while keeping its content.

When the change is unchanged (the recorded hash matches the current one) it leaves the
section alone: the `Code Review` job then skips (see `filter_job`) and the review stays
valid. Writes nothing to GitHub in that case, and nothing before the first review.

Best-effort: a GitHub API failure is logged and the run continues (the note is just not
added); the gate itself does not depend on it.
"""

import sys

from ci.jobs.scripts.workflow_hooks.review_threads import (
    REVIEW_COMMENT_TAG,
    REVIEW_STATE_MARKER_RE,
    fetch_review_section,
)
from ci.praktika.gh import GH
from ci.praktika.info import Info

PENDING_MARKER = "<!-- review-pending -->"
PENDING_NOTE = (
    "> [!NOTE]\n> A newer change was pushed. The review below is for the previous change; "
    f"a new review is pending.\n{PENDING_MARKER}"
)


def main(info):
    section = fetch_review_section(info)
    if not section or PENDING_MARKER in section:
        return  # no review yet, or already marked pending
    match = REVIEW_STATE_MARKER_RE.search(section)
    if not match:
        return
    reviewed_hash = match.group(1)
    current_hash = info.change_diff_hash()
    if current_hash is None or reviewed_hash == current_hash:
        return  # unchanged (or unknown) - keep the review as-is, the job will skip
    GH.post_updateable_comment(
        comment_tags_and_bodies={REVIEW_COMMENT_TAG: f"{PENDING_NOTE}\n\n{section}"}
    )
    print(f"Marked the AI review pending: reviewed [{reviewed_hash}] != current [{current_hash}]")


if __name__ == "__main__":
    info = Info()
    if info.pr_number <= 0:
        print("Not a pull request - skipping the review pending pre-hook")
        sys.exit(0)
    try:
        main(info)
    except Exception as e:  # noqa: BLE001 - best effort: never fail the config run
        print(f"WARNING: could not mark the review pending [{e}]")
    sys.exit(0)
