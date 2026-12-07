"""Config-time pre-hook that caches the review state so `filter_job` and the
`Code Review` job make no extra GitHub API calls.

It computes the hash of the current change, finds (or creates) the two review
comments - the human-readable summary and the machine-readable state marker - and
stores their ids and the recorded `[hash, verdict]` in kv data. The job then only
updates the comments by id. When the recorded review is for a different change the
state comment is marked outdated (not cleared).

Best-effort: any GitHub API failure is logged and the run continues. Then the kv
data is incomplete, so `filter_job` does not skip the `Code Review` job and the job
creates the comments itself - the gate still runs, just without the optimization.
"""

import sys

from ci.jobs.scripts.workflow_hooks.review_threads import (
    KV_CHANGE_DIFF_HASH,
    KV_REVIEW_STATE,
    KV_STATE_COMMENT_ID,
    KV_SUMMARY_COMMENT_ID,
    REVIEW_SUMMARY_MARKER,
    change_diff_hash,
    create_pr_comment,
    fetch_review_comments,
    render_review_state_body,
    update_pr_comment,
)
from ci.praktika.info import Info

SUMMARY_PLACEHOLDER = f"{REVIEW_SUMMARY_MARKER}\n#### AI Review\n\n_AI review pending…_\n"


def main(info):
    diff_hash = change_diff_hash(info)
    info.store_kv_data(KV_CHANGE_DIFF_HASH, diff_hash)

    found = fetch_review_comments(info)

    summary_id = found["summary_id"]
    if summary_id is None:
        summary_id = create_pr_comment(info, SUMMARY_PLACEHOLDER)
    info.store_kv_data(KV_SUMMARY_COMMENT_ID, summary_id)

    state_id = found["state_id"]
    state_hash, state_verdict = found["state_hash"], found["state_verdict"]
    if state_id is None:
        # No review yet: a `pending` marker, so `filter_job` does not skip the job.
        state_hash, state_verdict = "none", "pending"
        state_id = create_pr_comment(
            info,
            render_review_state_body(state_hash, state_verdict, outdated=False),
        )
    elif state_hash and state_hash != diff_hash:
        # The recorded review is for a different change - mark it outdated, keep it.
        update_pr_comment(
            info,
            state_id,
            render_review_state_body(state_hash, state_verdict, outdated=True),
        )
    info.store_kv_data(KV_STATE_COMMENT_ID, state_id)
    info.store_kv_data(KV_REVIEW_STATE, [state_hash, state_verdict] if state_hash else None)

    print(
        f"Review state cached: current hash [{diff_hash}], recorded [{state_hash}/{state_verdict}], "
        f"summary comment [{summary_id}], state comment [{state_id}]"
    )


if __name__ == "__main__":
    info = Info()
    if info.pr_number <= 0:
        print("Not a pull request - skipping the review state pre-hook")
        sys.exit(0)
    try:
        main(info)
    except Exception as e:  # noqa: BLE001 - best effort: never fail the config run
        print(f"WARNING: could not cache the review state [{e}] - Code Review will run and create its comments")
    sys.exit(0)
