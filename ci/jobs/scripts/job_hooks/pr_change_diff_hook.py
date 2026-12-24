"""Host pre-hook for `Style check`: put the pull request's change diff into the job's
`Info` kv data so the in-container `check_broken_links_in_diff` can read the added lines.

The diff is published to S3 by the Config workflow and `Info.get_change_diff` reads it
from there, which needs AWS access (the host has it) but no GitHub token. The style
container runs fork PR code and has neither the token nor AWS access, so the fetch has to
happen here, on the host, and reach the container through kv data. No-op outside pull
requests (`check_broken_links_in_diff` is a PR-only check).
"""

from __future__ import annotations

from ci.praktika.info import Info

CHANGE_DIFF_KV_KEY = "pr_change_diff"


def main():
    info = Info()
    if info.pr_number <= 0:
        return
    change_diff = info.get_change_diff() or {}
    diff = change_diff.get("diff") or ""
    info.store_kv_data(CHANGE_DIFF_KV_KEY, diff)
    print(f"Stored {len(diff)} bytes of the PR change diff in kv data")


if __name__ == "__main__":
    main()
