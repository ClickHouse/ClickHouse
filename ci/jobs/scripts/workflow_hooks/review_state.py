"""Config-time pre-hook that caches the review state in kv data, so `filter_job`
and the `Code Review` job make no extra GitHub API calls.

It computes the hash of the current change (`change_diff_hash`) and reads the review
comment's state marker (`fetch_review_state`), and stores the hash and the recorded
`[hash, verdict]` in kv. It writes nothing to GitHub - the `Code Review` job records
the marker when it runs.

Best-effort: any GitHub API failure is logged and the run continues. The kv data is
then incomplete, so `filter_job` does not skip the `Code Review` job and the job
recomputes what it needs - the gate still runs, just without the optimization.
"""

import sys

from ci.jobs.scripts.workflow_hooks.review_threads import (
    KV_CHANGE_DIFF_HASH,
    KV_REVIEW_STATE,
    change_diff_hash,
    fetch_review_state,
)
from ci.praktika.info import Info


def main(info):
    diff_hash = change_diff_hash(info)
    info.store_kv_data(KV_CHANGE_DIFF_HASH, diff_hash)
    state = fetch_review_state(info)
    info.store_kv_data(KV_REVIEW_STATE, list(state) if state else None)
    print(f"Review state cached: current hash [{diff_hash}], recorded {state}")


if __name__ == "__main__":
    info = Info()
    if info.pr_number <= 0:
        print("Not a pull request - skipping the review state pre-hook")
        sys.exit(0)
    try:
        main(info)
    except Exception as e:  # noqa: BLE001 - best effort: never fail the config run
        print(f"WARNING: could not cache the review state [{e}] - Code Review will recompute it")
    sys.exit(0)
