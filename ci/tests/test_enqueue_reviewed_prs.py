"""Eligibility for the scheduled `Enqueue Reviewed PRs` workflow."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ci.jobs.scripts import enqueue_reviewed_prs as queue

PAGE = "docs/guides/page.mdx"
TEST = "tests/queries/0_stateless/01234_example.sql"


@pytest.mark.parametrize(
    "association, paths, lines, eligible",
    [
        ("MEMBER", [PAGE, "docs/guides/navigation.json", "docs/images/example.webp"], 500, True),
        ("MEMBER", [f"docs/{i}.md" for i in range(101)], 101, True),
        ("COLLABORATOR", [PAGE], 1, False),
        ("CONTRIBUTOR", [PAGE], 1, False),
        ("MEMBER", [PAGE, TEST], 2, False),
        ("MEMBER", [PAGE, "src/main.cpp"], 2, False),
        ("MEMBER", ["docs/_site/scripts/update_kb.py"], 1, False),
        ("MEMBER", ["docs/AGENTS.md"], 1, False),
        ("MEMBER", ["docs-other/page.md"], 1, False),
        ("MEMBER", [], 0, False),
        ("CONTRIBUTOR", [TEST], 100, True),
        ("MEMBER", [TEST], 101, False),
        ("MEMBER", [f"tests/queries/0_stateless/{i}_test.sql" for i in range(101)], 0, False),
    ],
)
def test_whole_diff_must_qualify(association, paths, lines, eligible):
    pr = {
        "authorAssociation": association,
        "isDraft": False,
        "isInMergeQueue": False,
        "baseRefName": "master",
        "repository": {"defaultBranchRef": {"name": "master"}},
        "latestOpinionatedReviews": {"totalCount": 0, "nodes": []},
        "changedFiles": len(paths),
        "additions": lines,
        "deletions": 0,
    }
    blockers = queue.cheap_blockers(pr) or queue.path_blockers(pr, paths, [])
    assert (not blockers) == eligible


def test_check_old_names_and_require_the_complete_file_list():
    pr = {
        "number": 1,
        "authorAssociation": "MEMBER",
        "files": {"nodes": [{"path": PAGE}]},
        "changedFiles": 1,
        "additions": 1,
        "deletions": 0,
    }
    with patch.object(queue, "gh") as files:
        files.return_value = json.dumps({"filename": PAGE, "previous_filename": "src/main.cpp"})
        assert queue.file_blockers(pr, [])
        files.return_value = json.dumps({"filename": PAGE, "previous_filename": "docs/old.md"})
        assert not queue.file_blockers(pr, [])
        pr["changedFiles"] = 2
        assert queue.file_blockers(pr, [])


def test_changes_requested_after_ai_approval_block_even_a_clean_pr():
    approval = {"state": "APPROVED", "author": {"__typename": "Bot", "login": queue.APP_LOGIN}}
    objection = {"state": "CHANGES_REQUESTED", "author": {"__typename": "User", "login": "reviewer"}}
    current = {"mergeStateStatus": "CLEAN", "latestOpinionatedReviews": {"totalCount": 2, "nodes": [approval, objection]}}
    with patch.object(queue, "graphql", return_value={"repository": {"pullRequest": current}}):
        assert queue.merge_blockers({"number": 1}) == ["changes requested by reviewer"]
        objection["state"] = "APPROVED"
        assert not queue.merge_blockers({"number": 1})
