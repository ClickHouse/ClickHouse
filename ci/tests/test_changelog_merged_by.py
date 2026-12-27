"""
Tests for `merged by` in the changelog: the entry of a pull request written by an
AI agent also names the people who approved it, or the person who merged it if
nobody did (`ci/tools/changelog.py`), and the edit of the nightly job has to keep
that (`ci/jobs/changelog_nightly.py`).
"""

import os
import sys
from types import SimpleNamespace
from unittest import mock

import pytest

# `changelog.py` runs in the style-test container, where these are installed.
for module in ("github", "rapidfuzz", "tqdm"):
    pytest.importorskip(module)

REPO_ROOT = os.path.join(os.path.dirname(__file__), "../..")
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.join(REPO_ROOT, "ci/tools"))

import changelog  # noqa: E402  pylint: disable=wrong-import-position
from ci.jobs import changelog_nightly as cn  # noqa: E402  pylint: disable=wrong-import-position

REPO = "ClickHouse/ClickHouse"
URL = f"https://github.com/{REPO}"
MEMBERS = {"alice", "bob", "robot-clickhouse"}

AGENT = "([Groene AI](https://github.com/groeneai))"
BY_ALICE = "([Groene AI](https://github.com/groeneai), merged by [Alice A.](https://github.com/Alice))"
BY_ALICE_AND_BOB = (
    "([Groene AI](https://github.com/groeneai), merged by "
    "[Alice A.](https://github.com/Alice), [bob](https://github.com/bob))"
)


def _user(login, name=None, typename="User"):
    return {"__typename": typename, "login": login, "name": name}


def _review(state, author, submitted_at="2026-12-01T00:00:00Z"):
    return {"state": state, "author": author, "submittedAt": submitted_at}


def _pull_request(reviews=(), merged_by=None):
    return {"mergedBy": merged_by, "latestOpinionatedReviews": {"nodes": list(reviews)}}


def _logins(people):
    return [person.login for person in people]


def _link(number):
    return f"[#{number}]({URL}/pull/{number})"


def test_the_members_who_approved_are_named():
    pull_request = _pull_request(
        [
            _review("APPROVED", _user("Alice", "Alice A.")),
            _review("APPROVED", _user("bob")),
        ],
        merged_by=_user("carol", "Carol"),
    )
    people = changelog.choose_merged_by(pull_request, MEMBERS)
    assert people == [changelog.Person("Alice", "Alice A."), changelog.Person("bob", "bob")]
    assert changelog.format_merged_by(people) == (
        ", merged by [Alice A.](https://github.com/Alice), [bob](https://github.com/bob)"
    )


def test_the_approvers_are_in_the_order_of_their_approvals():
    # GitHub returns the same reviews in one order or another.
    reviews = [
        _review("APPROVED", _user("bob"), "2026-10-31T16:34:55Z"),
        _review("APPROVED", _user("Alice"), "2026-10-22T13:14:14Z"),
    ]
    for returned in (reviews, reviews[::-1]):
        people = changelog.choose_merged_by(_pull_request(returned), MEMBERS)
        assert _logins(people) == ["Alice", "bob"]


def test_an_approval_of_somebody_outside_of_the_organization_does_not_count():
    pull_request = _pull_request(
        [_review("APPROVED", _user("stranger")), _review("APPROVED", _user("bob"))],
        merged_by=_user("carol"),
    )
    assert _logins(changelog.choose_merged_by(pull_request, MEMBERS)) == ["bob"]


def test_without_an_approval_it_is_the_person_who_merged():
    # The only approval is not of a member, and the last word of a member is not
    # an approval.
    pull_request = _pull_request(
        [
            _review("APPROVED", _user("stranger")),
            _review("CHANGES_REQUESTED", _user("alice")),
            _review("DISMISSED", _user("bob")),
        ],
        merged_by=_user("carol", "Carol"),
    )
    assert changelog.choose_merged_by(pull_request, MEMBERS) == [
        changelog.Person("carol", "Carol")
    ]


@pytest.mark.parametrize(
    "robot",
    [
        _user("robot-clickhouse"),  # A member of the organization, but not a person
        _user("clickhouse-gh", typename="Bot"),
        _user("groeneai", "Groene AI"),
        None,  # A deleted account
    ],
)
def test_a_robot_is_never_named(robot):
    approved_by_robot = _pull_request([_review("APPROVED", robot)], merged_by=_user("carol"))
    assert _logins(changelog.choose_merged_by(approved_by_robot, MEMBERS | {"groeneai"})) == ["carol"]
    merged_by_robot = _pull_request([_review("APPROVED", _user("alice"))], merged_by=robot)
    assert _logins(changelog.choose_merged_by(merged_by_robot, MEMBERS)) == ["alice"]
    only_robots = _pull_request([_review("APPROVED", robot)], merged_by=robot)
    assert changelog.choose_merged_by(only_robots, MEMBERS | {"groeneai"}) == []
    assert changelog.format_merged_by([]) == ""


def _github(members, public, pull_requests):
    """A `GitHub` that knows these members and these pull requests."""
    organization = SimpleNamespace(
        get_members=lambda: [SimpleNamespace(login=login) for login in members],
        get_public_members=lambda: [SimpleNamespace(login=login) for login in public],
    )
    github = mock.Mock()
    github.get_organization.return_value = organization
    github._graphql.side_effect = lambda query, variables: {  # pylint: disable=protected-access
        "repository": {
            f"pr{number}": node
            for number, node in pull_requests.items()
            if f"pr{number}:" in query
        }
    }
    return github


PULL_REQUESTS = {
    1: _pull_request([_review("APPROVED", _user("Alice", "Alice A."))], _user("bob")),
    2: _pull_request([], _user("bob")),
    3: _pull_request([], _user("robot-clickhouse")),
}


def test_lookup_asks_once_and_leaves_out_who_has_nobody_to_name():
    github = _github(["Alice", "bob", "carol"], ["bob"], PULL_REQUESTS)
    merged_by = changelog.MergedBy(github, REPO)
    assert {n: _logins(p) for n, p in merged_by.get([1, 2, 3, 4]).items()} == {
        1: ["Alice"],
        2: ["bob"],
    }
    assert merged_by.get([1, 3]) == {1: [changelog.Person("Alice", "Alice A.")]}
    assert github._graphql.call_count == 1  # pylint: disable=protected-access
    github.get_organization.assert_called_once_with("ClickHouse")


def test_a_token_that_does_not_see_private_members_is_an_error():
    # Only the public members come back: the approval of a private one would be
    # dropped without a trace.
    github = _github(["bob"], ["bob"], PULL_REQUESTS)
    with pytest.raises(PermissionError, match="private membership"):
        changelog.MergedBy(github, REPO).get([1])
    # With `--allow-missing-merged-by` nobody is named, rather than somebody wrong.
    assert changelog.MergedBy(github, REPO, allow_missing=True).get([1, 2]) == {}
    github._graphql.assert_not_called()  # pylint: disable=protected-access


def test_generated_entry_of_an_agent_says_who_merged():
    def description(number, login, name):
        user = SimpleNamespace(
            _rawData={"login": login}, login=login, name=name, html_url=f"https://github.com/{login}"
        )
        with mock.patch.object(changelog, "gh", mock.Mock(get_user_cached=lambda _: user)):
            return changelog.Description(number, user, f"{URL}/pull/{number}", "Fixed it.", "Improvement")

    descriptions = {
        "Improvement": [
            description(1, "groeneai", "Groene AI"),
            description(2, "Alice", "Alice A."),
            description(3, "groeneai", "Groene AI"),
            changelog.ExistingEntry(5, "Improvement", f"* Copied. {_link(5)} {AGENT}."),
        ]
    }
    github = _github(["Alice", "bob", "carol"], ["bob"], PULL_REQUESTS)
    changelog.set_merged_by(descriptions, changelog.MergedBy(github, REPO))
    assert [entry.formatted_entry for entry in descriptions["Improvement"]] == [
        f"* Fixed it. {_link(1)} {BY_ALICE}.",
        # Not of an agent: the approvals of this one are nobody's business
        f"* Fixed it. {_link(2)} ([Alice A.](https://github.com/Alice)).",
        # Merged by a robot and approved by nobody
        f"* Fixed it. {_link(3)} {AGENT}.",
        f"* Copied. {_link(5)} {AGENT}.",
    ]
    query = github._graphql.call_args.args[0]  # pylint: disable=protected-access
    assert "pr1:" in query and "pr3:" in query and "pr2:" not in query


def test_merged_by_is_added_to_a_written_changelog(tmp_path):
    path = tmp_path / "CHANGELOG.md"
    text = "\n".join(
        [
            f"* One. {_link(1)} {AGENT}.",
            f"* Two entries in one. {_link(2)} {AGENT}. {_link(1)} {AGENT}.",
            f"* Nobody to name. {_link(3)} {AGENT}.",
            f"* Of a person, mentions {_link(1)}. {_link(7)} ([Alice A.](https://github.com/Alice)).",
            f"* Backported in [#9]({URL}/issues/9): One. {_link(1)} {AGENT}.",
        ]
    )
    path.write_text(text + "\n", encoding="utf-8")
    by_bob = AGENT[:-1] + ", merged by [bob](https://github.com/bob))"
    expected = "\n".join(
        [
            f"* One. {_link(1)} {BY_ALICE}.",
            f"* Two entries in one. {_link(2)} {by_bob}. {_link(1)} {BY_ALICE}.",
            f"* Nobody to name. {_link(3)} {AGENT}.",
            f"* Of a person, mentions {_link(1)}. {_link(7)} ([Alice A.](https://github.com/Alice)).",
            f"* Backported in [#9]({URL}/issues/9): One. {_link(1)} {BY_ALICE}.",
        ]
    )
    github = _github(["Alice", "bob", "carol"], ["bob"], PULL_REQUESTS)
    changelog.add_merged_by([path], REPO, changelog.MergedBy(github, REPO))
    assert path.read_text(encoding="utf-8") == expected + "\n"
    # What is said already is not asked about again, nor said twice
    github = _github(["Alice", "bob", "carol"], ["bob"], {3: PULL_REQUESTS[3]})
    changelog.add_merged_by([path], REPO, changelog.MergedBy(github, REPO))
    assert path.read_text(encoding="utf-8") == expected + "\n"
    query = github._graphql.call_args.args[0]  # pylint: disable=protected-access
    assert "pr3:" in query and "pr1:" not in query


RELEASED = '### <a id="2611"></a> ClickHouse release 26.11, 2026-11-24'
IN_PROGRESS = '### <a id="2612"></a> ClickHouse release 26.12, FIXME (in progress)'


def _changelog(raw, section):
    """`CHANGELOG.md` of the nightly job: the raw blocks, the in-progress section
    and a released one."""
    return "\n".join(
        ([cn.RAW_BEGIN, "#### Improvement"] + raw + [cn.RAW_END, ""] if raw else [])
        + [IN_PROGRESS, "", "#### Improvement"]
        + section
        + ["", RELEASED, "", "#### Improvement", f"* Released. {_link(50)} {AGENT}."]
    )


OLD = _changelog(
    raw=[f"* Raw entry. {_link(1)} {BY_ALICE}."],
    section=[
        f"* Integrated before. {_link(2)} {BY_ALICE_AND_BOB}.",
        f"* Written before the rule. {_link(3)} {AGENT}.",
    ],
)


def _edited(*section):
    return _changelog(raw=[], section=list(section))


def test_the_edit_keeps_merged_by():
    kept = _edited(
        # Rewritten and merged into one bullet: each link keeps its citation
        f"* Now one entry. {_link(2)} {BY_ALICE_AND_BOB}. {_link(1)} {BY_ALICE}.",
        f"* Written before the rule. {_link(3)} {AGENT}.",
    )
    assert cn.lost_merged_by(OLD, kept, "2612") == []
    # An entry that a revert cancelled is gone with its citation
    assert cn.lost_merged_by(OLD, _edited(f"* Raw entry. {_link(1)} {BY_ALICE}."), "2612") == []


@pytest.mark.parametrize(
    "citation",
    [
        AGENT,  # Shortened
        BY_ALICE_AND_BOB,  # Somebody else's
        "([Groene AI](https://github.com/groeneai), [Alice A.](https://github.com/Alice))",
    ],
)
def test_the_edit_that_changes_merged_by_is_caught(citation):
    edited = _edited(
        f"* Rewritten. {_link(1)} {citation}.",
        f"* Integrated before. {_link(2)} {BY_ALICE_AND_BOB}.",
    )
    assert cn.lost_merged_by(OLD, edited, "2612") == ["1"]


def test_every_attribution_has_to_keep_merged_by():
    # `#1` re-applied `#2` and is attributed on its entry as well: once as it
    # was, once shortened.
    edited = _edited(
        f"* Raw entry. {_link(1)} {BY_ALICE}.",
        f"* Integrated before. {_link(2)} {BY_ALICE_AND_BOB}. {_link(1)} {AGENT}.",
    )
    assert cn.lost_merged_by(OLD, edited, "2612") == ["1"]


TRUSTED_LAMBDA = "mint-token-trusted-lambda-terraform"


def _shell(commands, script_ok=True, changed=True):
    """`Shell.check` of the nightly job: records the commands with the
    environment they are given, and answers for the script and for
    `git diff --quiet`."""

    def check(command, **kwargs):
        commands.append((command, kwargs.get("env")))
        if "changelog.py" in command:
            return script_ok
        if command.startswith("git diff --quiet"):
            return not changed
        return True

    return mock.patch.object(cn.Shell, "check", side_effect=check)


def _lambda(token="token-of-the-trusted-lambda"):
    """The call of the AWS Lambda that mints a token. Nothing above it is
    replaced, so the test sees which lambda the job asks."""
    return mock.patch.object(
        cn.GHAuth, "_get_access_token_from_lambda", return_value=token
    )


def _lines(commands):
    return [command for command, _ in commands]


def test_nightly_job_adds_merged_by_where_it_is_missing():
    commands = []
    with _lambda() as mint, _shell(commands):
        assert cn.add_merged_by("26.12").startswith("Added")
    lines = _lines(commands)
    assert lines[1] == (
        'docker run --rm -u "$(id -u):$(id -g)" -e PYTHONUNBUFFERED=1 -e CI=1 '
        "-e GH_TOKEN --network=host --volume=$(pwd):/wd --workdir=/wd "
        "clickhouse/style-test:latest sh -c "
        "'./ci/tools/changelog.py -v --gh-user-or-token \"$GH_TOKEN\" "
        "--add-merged-by CHANGELOG.md'"
    )
    assert lines[-2] == "git add CHANGELOG.md"
    assert lines[-1].startswith(
        "git commit -m 'Update changelog for 26.12: say who merged"
    )
    # The commit is not a generation: it does not move the generation point
    assert cn.STATE_TRAILER not in lines[-1]
    assert mint.call_count == 1


def test_the_script_gets_a_token_that_can_read_the_membership():
    """The token that the job refreshes for `gh` is minted by the default
    lambda and is shown only the public members, which the script takes for an
    error. The script gets a token of the trusted lambda, and only the script."""
    commands = []
    with _lambda() as mint, _shell(commands):
        assert cn._run_changelog_script("--from v1 --output out.md abc")
    assert [call.args[0] for call in mint.call_args_list] == [TRUSTED_LAMBDA]
    script = [env for line, env in commands if "changelog.py" in line]
    assert [env["GH_TOKEN"] for env in script] == ["token-of-the-trusted-lambda"]
    # It is in the environment of that command alone: not on a command line,
    # which is logged, and `gh` is not logged in with it
    lines = _lines(commands)
    assert not [line for line in lines if "token-of-the-trusted-lambda" in line]
    assert not [line for line in lines if line.startswith("gh ")]
    assert [env for line, env in commands if "changelog.py" not in line] == [None]


def test_the_token_of_gh_is_not_the_trusted_one():
    """`gh` is what the editing agent runs: its token stays the one of the
    default lambda."""
    with mock.patch.object(cn.GHAuth, "auth_with_lambda", return_value=True) as login:
        cn.refresh_gh_token()
    assert TRUSTED_LAMBDA not in [call.args[0] for call in login.call_args_list]


def test_nightly_job_does_not_run_the_script_without_that_token():
    commands = []
    failure = RuntimeError("Lambda returned FunctionError")
    with mock.patch.object(
        cn.GHAuth, "_get_access_token_from_lambda", side_effect=failure
    ), _shell(commands):
        with pytest.raises(RuntimeError, match="FunctionError"):
            cn.add_merged_by("26.12")
    assert not commands


def test_nightly_job_commits_nothing_when_nothing_is_missing():
    commands = []
    with _lambda(), _shell(commands, changed=False):
        assert cn.add_merged_by("26.12").startswith("No attribution")
    assert not [c for c in _lines(commands) if c.startswith(("git add", "git commit"))]


def test_nightly_job_reports_a_failure_of_the_script():
    commands = []
    with _lambda(), _shell(commands, script_ok=False):
        with pytest.raises(RuntimeError, match="--add-merged-by failed"):
            cn.add_merged_by("26.12")
    assert not [c for c in _lines(commands) if c.startswith("git")]
