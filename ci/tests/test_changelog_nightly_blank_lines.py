"""
Tests for the blank lines of the in-progress section in the nightly changelog
job (`ci/jobs/changelog_nightly.py`): the entries of a category are on
consecutive lines.

On 2026-12-15 the editing agent appended 47 entries to four categories with a
blank line above each of them
(https://github.com/ClickHouse/ClickHouse/pull/133137#discussion_r4934737096).
One such line is enough for Markdown to render every entry of the category as
a paragraph of its own, and nothing in the job looked at the layout. The job
now removes these lines itself from an edit that the verification accepted,
and verifies the result once more.
"""

import contextlib
import os
import sys
from types import SimpleNamespace
from unittest import mock

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from ci.jobs import changelog_nightly as cn

ANCHOR = "2612"
TITLE = '### <a id="2612"></a> ClickHouse release 26.12, FIXME (in progress)'
RELEASED = '### <a id="2611"></a> ClickHouse release 26.11, 2026-11-26'


def _text(*section, released=("#### Improvement", "* Old.", "", "* Older.")):
    """A changelog with the lines of the in-progress section in the middle:
    a list above it and a released section below it, both with blank lines
    between their items, which are not of this job's business."""
    return "\n".join(
        [
            "### Table of Contents",
            "* First.",
            "",
            "* Second.",
            "",
            TITLE,
            "",
            *section,
            "",
            RELEASED,
            "",
            *released,
            "",
        ]
    )


def _tidy(*section):
    return cn.remove_blank_lines_between_entries(_text(*section), ANCHOR)


def test_blank_lines_between_entries_are_removed():
    # What the edit of 2026-12-15 looked like: the entries of the earlier days,
    # then the new ones, each after a blank line
    assert _tidy(
        "#### New Feature",
        "* Earlier.",
        "* Earlier too.",
        "",
        "* New.",
        "",
        "* New too.",
        "",
        "#### Improvement",
        "* Earlier.",
        "",
        "* New.",
    ) == _text(
        "#### New Feature",
        "* Earlier.",
        "* Earlier too.",
        "* New.",
        "* New too.",
        "",
        "#### Improvement",
        "* Earlier.",
        "* New.",
    )


def test_several_blank_lines_and_lines_of_spaces_are_removed_as_well():
    assert _tidy("#### New Feature", "* One.", "", " \t", "", "* Two.") == _text(
        "#### New Feature", "* One.", "* Two."
    )


def test_blank_lines_around_headers_stay():
    section = (
        "#### New Feature",
        # Not the layout of this job, but not between two entries either
        "",
        "* One.",
        "",
        "",
        "#### Improvement",
        "* Two.",
    )
    assert _tidy(*section) == _text(*section)


def test_what_is_not_an_entry_stays():
    section = (
        "#### New Feature",
        "* One.",
        "",
        "  The second paragraph of the entry above.",
        "",
        "* Two.",
        "",
        "A note that is not an entry.",
        "",
        "* Three.",
    )
    assert _tidy(*section) == _text(*section)


def test_other_sections_are_not_touched():
    # The table of contents above and the released section below have blank
    # lines between their items, see `_text`. A section of another release
    # that is in progress does not change either.
    text = _text("#### New Feature", "* One.", "* Two.")
    assert cn.remove_blank_lines_between_entries(text, ANCHOR) == text
    assert cn.remove_blank_lines_between_entries(text, "2701") == text
    # And nothing changes when the section is the last one of the file
    last = "\n".join([TITLE, "", "#### New Feature", "* One.", "", "* Two.", ""])
    assert cn.remove_blank_lines_between_entries(last, ANCHOR) == "\n".join(
        [TITLE, "", "#### New Feature", "* One.", "* Two.", ""]
    )


def test_everything_else_stays_byte_for_byte():
    # `str.splitlines` would split the entry at these characters, and would
    # lose the difference between a file that ends with a line break and one
    # that does not
    entry = "* A form feed \x0c, a line separator   and a carriage return \r."
    for end in ("", "\n", "\n\n"):
        text = "\n".join([TITLE, "", "#### New Feature", entry, "", "* Two."]) + end
        assert cn.remove_blank_lines_between_entries(text, ANCHOR) == (
            "\n".join([TITLE, "", "#### New Feature", entry, "* Two."]) + end
        )


def test_it_is_done_once():
    once = _tidy("#### New Feature", "* One.", "", "* Two.", "", "", "* Three.")
    assert cn.remove_blank_lines_between_entries(once, ANCHOR) == once


BEFORE = _text("#### New Feature", "* One.")
WITH_BLANK_LINES = _text("#### New Feature", "* One.", "", "* Two.", "", "* Three.")
WITHOUT_THEM = _text("#### New Feature", "* One.", "* Two.", "* Three.")


@contextlib.contextmanager
def _job(tmp_path, monkeypatch, agent, rejection=None):
    """The surroundings of `edit_raw_entries` in a directory with
    `CHANGELOG.md` as the generate commit left it (`BEFORE`): `agent` is what
    the editing agent does there, and the verification answers `rejection`,
    or what `rejection` says about the text if it is a function. Gives the
    texts that were verified, written and committed."""
    monkeypatch.chdir(tmp_path)
    os.makedirs("ci/tmp")
    seen = SimpleNamespace(verified=[], written=[], committed=[])
    write = cn._write_changelog

    def reset(*_):
        write(BEFORE)

    def record(text):
        seen.written.append(text)
        write(text)

    def check(command, **_):
        if "codex exec" in command:
            agent()
        if command.startswith("git commit"):
            seen.committed.append(cn._read_changelog())
        return True

    def verify(*_):
        # Like the real one, which rejects commits and stray files of the
        # agent before it reads the changelog
        if isinstance(rejection, str):
            return rejection
        seen.verified.append(cn._read_changelog())
        return rejection(seen.verified[-1]) if rejection else None

    reset()
    reverts = dict.fromkeys(("ledger", "missing", "amend", "case_five"), [])
    reverts.update(dict.fromkeys(("credits", "cancelling", "brought_back"), {}))
    with mock.patch.object(cn.Secret, "Config"), mock.patch.object(
        cn.subprocess, "run"
    ), mock.patch.object(cn.Shell, "check", side_effect=check), mock.patch.object(
        cn, "_sha", return_value="base"
    ), mock.patch.object(
        cn, "_untracked_files", return_value=set()
    ), mock.patch.object(
        cn, "_reset_worktree", side_effect=reset
    ) as seen.reset, mock.patch.object(
        cn, "_write_changelog", side_effect=record
    ), mock.patch.object(
        cn, "refresh_gh_token"
    ), mock.patch.object(
        cn, "release_range_prs", return_value=()
    ), mock.patch.object(
        cn, "analyze_reverts", return_value=reverts
    ), mock.patch.object(
        cn, "revert_licensed_deletions", return_value={}
    ), mock.patch.object(
        cn, "verify_edit", side_effect=verify
    ), mock.patch.object(
        cn.time, "sleep"
    ):
        yield seen


def test_the_job_removes_them_from_an_accepted_edit(tmp_path, monkeypatch):
    with _job(
        tmp_path, monkeypatch, lambda: cn._write_changelog(WITH_BLANK_LINES)
    ) as seen:
        info = cn.edit_raw_entries("26.12")
    # The edit of the agent is verified first, and what is committed is
    # verified as well
    assert seen.verified == [WITH_BLANK_LINES, WITHOUT_THEM]
    assert seen.committed == [WITHOUT_THEM]
    assert info == (
        "Edited the raw entries and committed the result, without the 2 blank "
        "lines that the edit left between entries"
    )


def test_the_job_leaves_an_edit_without_them_alone(tmp_path, monkeypatch):
    with _job(tmp_path, monkeypatch, lambda: cn._write_changelog(WITHOUT_THEM)) as seen:
        info = cn.edit_raw_entries("26.12")
    assert seen.verified == seen.committed == [WITHOUT_THEM]
    assert info == "Edited the raw entries and committed the result"
    # The agent of this test wrote the file, and the job did not
    assert seen.written == [WITHOUT_THEM]


def test_a_rejected_edit_is_left_as_it_is(tmp_path, monkeypatch):
    with _job(
        tmp_path,
        monkeypatch,
        lambda: cn._write_changelog(WITH_BLANK_LINES),
        rejection="Entries disappeared",
    ) as seen:
        with pytest.raises(RuntimeError, match="after 3 attempts: Entries disappeared"):
            cn.edit_raw_entries("26.12")
    assert not seen.committed
    # The agent of this test in each of the three attempts, and not the job
    assert seen.written == [WITH_BLANK_LINES] * 3


def test_the_result_has_to_pass_the_verification_as_well(tmp_path, monkeypatch):
    with _job(
        tmp_path,
        monkeypatch,
        lambda: cn._write_changelog(WITH_BLANK_LINES),
        rejection=lambda text: "Not this text" if text == WITHOUT_THEM else None,
    ) as seen:
        with pytest.raises(RuntimeError, match="after 3 attempts: Not this text"):
            cn.edit_raw_entries("26.12")
    assert seen.verified == [WITH_BLANK_LINES, WITHOUT_THEM] * 3
    assert not seen.committed


def test_an_unreadable_file_does_not_get_past_the_rejection(tmp_path, monkeypatch):
    """The verification rejects an agent that made commits before it reads
    the changelog, and the job then resets the branch to the generate commit.
    A read of the file ahead of the verification would raise instead when the
    agent has also removed the file, and the commits of the agent would stay
    on the branch that the next step pushes."""
    with _job(
        tmp_path,
        monkeypatch,
        lambda: os.unlink(cn.CHANGELOG_FILE),
        rejection="The editing agent created commits",
    ) as seen:
        with pytest.raises(RuntimeError, match="The editing agent created commits"):
            cn.edit_raw_entries("26.12")
    # Before each of the three attempts and after the last one
    assert seen.reset.call_count == 4
    assert cn._read_changelog() == BEFORE
