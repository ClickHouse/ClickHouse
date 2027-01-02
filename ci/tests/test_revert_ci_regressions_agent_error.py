"""
Tests that a run of `ci/jobs/revert_ci_regressions.py` in which the agent gave no verdict on an investigation is
not green: the rows are recorded, the step that follows still runs, and the run has a failed step naming the
failures the agent did not answer.
"""

import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ci.jobs import revert_ci_regressions as job
from ci.praktika.result import Result

STEP = "Agent verdicts"


def failure(test_name):
    return job.Failure(
        test_name=test_name,
        check_names=["Stateless tests (amd_debug)"],
        failure_count=3,
        commit_count=2,
        first_failure_time="2026-12-25 01:00:00",
        last_failure_time="2026-12-25 03:00:00",
        commit_shas=["a" * 40, "b" * 40],
        report_url="https://example.com/report",
        context="Code: 49. DB::Exception: Logical error: 'Bad cast' (LOGICAL_ERROR)",
    )


class Database:
    """Stands in for `CIDB`: the rows it was given."""

    def __init__(self):
        self.inserted = []

    def query(self, query):
        return ""

    def insert_rows(self, jsons, table=""):
        self.inserted += [json.loads(row) for row in jsons]


class RunInfo:
    """Stands in for `Info` in `run` and `record`."""

    sha = "c" * 40
    repo_name = "ClickHouse/ClickHouse"
    git_branch = job.BASE_BRANCH

    def get_job_url(self):
        return "https://example.com/job"


def name(index):
    """A failure name with a comma in it, as `Hung check failed, possible deadlock found` has."""
    return f"0300{index}_test, case {index}"


def run_job(monkeypatch, tmp_path, verdicts, dry_run=False):
    """`run` over one failure per verdict, with the agent replaced by its outcome; the steps, the rows that were
    recorded and the calls of the step that follows."""
    database, enqueued = Database(), []
    failures = [failure(name(index)) for index in range(len(verdicts))]
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(job, "Info", RunInfo)
    monkeypatch.setattr(job, "prepare", lambda info: True)
    monkeypatch.setattr(job, "connect", lambda: database)
    monkeypatch.setattr(job, "select_failures", lambda cidb, now, dry_run=False: failures)
    monkeypatch.setattr(
        job,
        "investigate",
        lambda failure, index, repo: job.Investigation(failure=failure, verdict=verdicts[index]),
    )
    monkeypatch.setattr(job, "enqueue_open_reverts", lambda *args: enqueued.append(args))
    results = []
    job.run(results, dry_run=dry_run)
    return results, database.inserted, enqueued


def test_a_run_the_agent_answered_has_no_such_step(monkeypatch, tmp_path):
    results, rows, enqueued = run_job(monkeypatch, tmp_path, ["not_a_regression", "inconclusive"])
    steps = {result.name: result for result in results}
    assert STEP not in steps
    assert steps["Record investigations"].is_ok()
    assert len(rows) == 2 and len(enqueued) == 1


@pytest.mark.parametrize("verdicts", [["error"], ["inconclusive", "error"], ["error", "error"]])
def test_a_run_the_agent_did_not_answer_is_red_and_loses_nothing(monkeypatch, tmp_path, verdicts):
    results, rows, enqueued = run_job(monkeypatch, tmp_path, verdicts)
    steps = {result.name: result for result in results}
    assert not steps[STEP].is_ok()
    assert not Result.create_from(results=results).is_ok()
    # Exactly the unanswered failures are named, one per line.
    unanswered = [name(index) for index, verdict in enumerate(verdicts) if verdict == "error"]
    assert steps[STEP].info.splitlines()[1:] == unanswered
    # The rows are written, the `error` ones included, and the last step still runs.
    assert [row["verdict"] for row in rows] == verdicts
    assert steps["Record investigations"].is_ok()
    assert len(enqueued) == 1


def test_a_dry_run_says_it_too(monkeypatch, tmp_path):
    results, rows, enqueued = run_job(monkeypatch, tmp_path, ["error"], dry_run=True)
    assert not {result.name: result for result in results}[STEP].is_ok()
    assert rows == [] and enqueued == []
