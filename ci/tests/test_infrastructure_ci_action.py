import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from praktika.issue import Issue
from praktika.result import Result


def make_issue(action):
    return Issue.create_from(
        "Infrastructure failure",
        f"Failure reason: Connection refused\nJob pattern: %Stateless%\nTest pattern: %\nCI action: {action}",
        ["testing", "infrastructure"],
        number=1,
        url="https://github.com/ClickHouse/ClickHouse/issues/1",
    )


def test_blocking_infrastructure_failure_keeps_issue_link():
    failure = Result(name="test", status="FAIL", info="Connection refused")
    job = Result(name="Stateless tests", status="FAIL", results=[failure])
    issue = make_issue("block")
    assert issue.check_result(job, job_name=job.name)
    assert failure.has_label(Result.Label.ISSUE)
    assert failure.get_label_link(Result.Label.ISSUE) == issue.url
    assert failure.has_label(Result.Label.BLOCKER)


def test_ignore_does_not_override_an_existing_blocker():
    issue = make_issue("ignore")
    for blocked in (False, True):
        result = Result(name="test", status="FAIL", info="Connection refused")
        if blocked:
            result.set_label(Result.Label.BLOCKER)
        assert issue.check_result(result, job_name="Stateless tests")
        assert result.has_label(Result.Label.ISSUE)
        assert result.has_label(Result.Label.BLOCKER) == blocked


def test_block_does_not_apply_to_an_unmatched_failure():
    result = Result(name="test", status="FAIL", info="Timeout")
    assert not make_issue("block").check_result(result, job_name="Stateless tests")
    assert not result.has_label(Result.Label.ISSUE)
    assert not result.has_label(Result.Label.BLOCKER)
