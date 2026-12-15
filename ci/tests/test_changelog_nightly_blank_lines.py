"""
Tests for the blank lines of the in-progress section in the nightly changelog
job (`ci/jobs/changelog_nightly.py`): the entries of a category are on
consecutive lines.

On 2026-12-15 the editing agent appended 47 entries to four categories with a
blank line above each of them
(https://github.com/ClickHouse/ClickHouse/pull/133137#discussion_r4934737096).
One such line is enough for Markdown to render every entry of the category as
a paragraph of its own, and nothing in the job looked at the layout. The job
now removes these lines itself after the agent ran, before the verification.
"""

import os
import sys
from unittest import mock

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


def _job(tmp_path, monkeypatch, edit):
    """`edit_raw_entries` in a directory with `CHANGELOG.md`, where the agent
    writes `edit` into the file and the verification accepts what it is shown.
    Returns the result of the step, the text that was verified and the text
    that was committed."""
    monkeypatch.chdir(tmp_path)
    os.makedirs("ci/tmp")
    cn._write_changelog(_text("#### New Feature", "* One."))
    verified, committed = [], []

    def check(command, **_):
        if "codex exec" in command:
            cn._write_changelog(edit)
        if command.startswith("git commit"):
            committed.append(cn._read_changelog())
        return True

    def verify(*_):
        verified.append(cn._read_changelog())

    reverts = dict.fromkeys(("ledger", "missing", "amend", "case_five"), [])
    reverts.update(dict.fromkeys(("credits", "cancelling", "brought_back"), {}))
    with mock.patch.object(cn.Secret, "Config"), mock.patch.object(
        cn.subprocess, "run"
    ), mock.patch.object(cn.Shell, "check", side_effect=check), mock.patch.object(
        cn, "_sha", return_value="base"
    ), mock.patch.object(
        cn, "_untracked_files", return_value=set()
    ), mock.patch.object(
        cn, "_reset_worktree"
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
    ):
        info = cn.edit_raw_entries("26.12")
    return info, verified, committed


def test_the_job_removes_them_before_the_verification(tmp_path, monkeypatch):
    edit = _text("#### New Feature", "* One.", "", "* Two.", "", "* Three.")
    tidy = _text("#### New Feature", "* One.", "* Two.", "* Three.")
    info, verified, committed = _job(tmp_path, monkeypatch, edit)
    # The verification is shown the text that is committed, not the agent's
    assert verified == [tidy]
    assert committed == [tidy]
    assert info == (
        "Edited the raw entries and committed the result, without the 2 blank "
        "lines that the edit left between entries"
    )


def test_the_job_leaves_an_edit_without_them_alone(tmp_path, monkeypatch):
    edit = _text("#### New Feature", "* One.", "* Two.")
    with mock.patch.object(cn, "_write_changelog", wraps=cn._write_changelog) as write:
        info, verified, committed = _job(tmp_path, monkeypatch, edit)
    assert verified == committed == [edit]
    assert info == "Edited the raw entries and committed the result"
    # Written by the test (the file before the edit, the edit), not by the job
    assert [call.args[0] for call in write.call_args_list] == [
        _text("#### New Feature", "* One."),
        edit,
    ]
