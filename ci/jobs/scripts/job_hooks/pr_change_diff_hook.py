"""Host pre-hook for `Style check`: write the pull request's change diff into the
checkout so the in-container `check_broken_links_in_diff` can read the added lines.

The diff is published to S3 by the Config workflow and `Info.get_change_diff` reads it
from there, which needs AWS access (the host has it) but no GitHub token - so the style
container, which runs fork PR code, needs neither the token nor AWS access. No-op outside
pull requests (`check_broken_links_in_diff` is a PR-only check).
"""

from __future__ import annotations

from pathlib import Path

from ci.praktika.info import Info

OUT_FILE = Path("./ci/tmp/pr_change.diff")


def main():
    info = Info()
    OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    if info.pr_number <= 0:
        OUT_FILE.write_text("", encoding="utf8")
        return
    change_diff = info.get_change_diff() or {}
    diff = change_diff.get("diff") or ""
    OUT_FILE.write_text(diff, encoding="utf8")
    print(f"Wrote {len(diff)} bytes of the PR change diff to {OUT_FILE}")


if __name__ == "__main__":
    main()
