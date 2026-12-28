"""
Tests for the dry run of `Revert CI regressions`
(`ci/jobs/revert_ci_regressions.py`): `dry_run_action` evaluates the guards of
a revert for real and must change nothing on the remote. `already_handled`
deletes the orphan branch of a failed revert attempt, so a dry run tells it not
to.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
# `ci/defs/defs.py` does `from praktika import ...`, so `ci/` itself must be on
# the path for `import praktika` to resolve to `ci/praktika`.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ci.jobs import revert_ci_regressions as job  # noqa: E402


class _Remote:
    """A remote that has the branch `revert-7` and no pull request from it."""

    def __init__(self, monkeypatch):
        self.pushed = []
        monkeypatch.setattr(job.Shell, "get_output", self.get_output)
        monkeypatch.setattr(job.Git, "push", self.push)
        monkeypatch.setattr(job, "pull_requests_from_branch", lambda repo, branch: [])
        monkeypatch.setattr(job, "search_pull_requests", lambda repo, search, fields: [])

    def get_output(self, command, **kwargs):
        if command.startswith("git ls-remote --heads origin"):
            return "0123456789abcdef0123456789abcdef01234567\trefs/heads/revert-7"
        assert command.startswith(f"git log origin/{job.BASE_BRANCH} "), command
        return ""

    def push(self, repo, refspec, **kwargs):
        self.pushed.append(refspec)
        return True


def test_a_run_deletes_the_orphan_branch_of_a_failed_revert(monkeypatch):
    remote = _Remote(monkeypatch)
    assert job.already_handled("a" * 40, 7, "ClickHouse/ClickHouse") == ""
    assert remote.pushed == [":refs/heads/revert-7"]


def test_a_dry_run_leaves_the_orphan_branch_on_the_remote(monkeypatch, capsys):
    remote = _Remote(monkeypatch)
    assert job.already_handled("a" * 40, 7, "ClickHouse/ClickHouse", dry_run=True) == ""
    assert remote.pushed == []
    assert "revert-7 exists on the remote" in capsys.readouterr().out


def test_the_dry_run_of_a_revert_pushes_nothing(monkeypatch):
    remote = _Remote(monkeypatch)
    merge_commit = "a" * 40
    pull_request = {"number": 7, "mergeCommit": {"oid": merge_commit}}
    monkeypatch.setattr(job.GHAuth, "auth", lambda **kwargs: True)
    monkeypatch.setattr(job, "get_pull_request", lambda number, repo: pull_request)
    monkeypatch.setattr(job, "culprit_guard", lambda *args: "")
    monkeypatch.setattr(job.Shell, "check", lambda command, **kwargs: True)
    investigation = job.Investigation(
        failure=None,
        verdict="regression",
        confidence="high",
        offending_pull_request_number=7,
        offending_commit_sha=merge_commit,
    )

    job.dry_run_action(investigation, "ClickHouse/ClickHouse", None)

    assert remote.pushed == []
    assert investigation.action == job.Action.REVERTED
