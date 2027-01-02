"""
Tests for `prepare` of `Revert CI regressions`
(`ci/jobs/revert_ci_regressions.py`): how the shallow checkout of the job gets
the history of the base branch.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
# `ci/defs/defs.py` does `from praktika import ...`, so `ci/` itself must be on
# the path for `import praktika` to resolve to `ci/praktika`.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ci.jobs import revert_ci_regressions as job  # noqa: E402

CHECKED_OUT = "9186d8009b1f21aa76816629938585610560edd8"


class _Info:
    git_branch = job.BASE_BRANCH


class _Shell:
    """Records the commands `prepare` runs and answers the ones it reads."""

    def __init__(self, pack_dir, shallow="true"):
        self.pack_dir = str(pack_dir)
        self.shallow = shallow
        self.commands = []
        # Positions in `commands` of the ones that ran while the pack of the
        # checkout was already marked as a promisor pack.
        self.after_marking = []

    def get_output(self, command, **kwargs):
        self.commands.append(command)
        if "--is-shallow-repository" in command:
            return self.shallow
        if command == "git rev-parse HEAD":
            return CHECKED_OUT + "\n"
        if "--git-path objects/pack" in command:
            return self.pack_dir
        raise AssertionError(command)

    def check(self, command, **kwargs):
        self.commands.append(command)
        if os.path.exists(os.path.join(self.pack_dir, "pack-1.promisor")):
            self.after_marking.append(len(self.commands) - 1)
        return True


def test_a_shallow_checkout_is_deepened_from_the_commit_it_is_at(monkeypatch, tmp_path):
    (tmp_path / "pack-1.pack").touch()
    shell = _Shell(tmp_path)
    monkeypatch.setattr(job, "Shell", shell)

    assert job.prepare(_Info())

    unshallow = [command for command in shell.commands if "--unshallow" in command]
    assert len(unshallow) == 1 and unshallow[0].endswith(f" origin {CHECKED_OUT}")
    # What was merged since the checkout comes with the fetch of the branch,
    # and that fetch runs after the pack of the checkout was marked as a
    # promisor pack: any other fetch before the marking, however it names the
    # branch, is the one that makes git repack the checkout.
    before_marking = [
        command
        for position, command in enumerate(shell.commands)
        if "git fetch" in command and position not in shell.after_marking
    ]
    assert before_marking == unshallow
    branch = f"+refs/heads/{job.BASE_BRANCH}:refs/remotes/origin/{job.BASE_BRANCH}"
    assert any(
        command.startswith("git fetch ") and branch in command
        for position, command in enumerate(shell.commands)
        if position in shell.after_marking
    )


def test_a_full_checkout_is_not_deepened(monkeypatch, tmp_path):
    shell = _Shell(tmp_path, shallow="false")
    monkeypatch.setattr(job, "Shell", shell)

    assert job.prepare(_Info())

    assert not any("--unshallow" in command for command in shell.commands)
    assert "git rev-parse HEAD" not in shell.commands
