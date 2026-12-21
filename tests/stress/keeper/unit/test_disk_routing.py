"""Device-free checks for the scheduled Keeper disk campaign and its one retry."""

import json
from pathlib import Path

import pytest
import yaml

from keeper.unit.test_disk_evidence import case as case


def test_scheduled_faults_have_a_conditional_alternate():
    workflow = yaml.safe_load(Path(".github/workflows/nightly_keeper_faults.yml").read_text())
    jobs = workflow["jobs"]
    primary = jobs["keeper_stress_faults"]
    assert "keeper_stress_faults_retry" in jobs
    retry = jobs["keeper_stress_faults_retry"]
    assert primary["runs-on"] != retry["runs-on"]
    assert "keeper_stress_faults" in retry["needs"]
    assert "retry_requested" in retry["if"]
    assert "keeper_stress_faults_retry" in jobs["finish_workflow"]["needs"]


def test_released_capacity_failure_has_structured_evidence(case, monkeypatch, tmp_path):
    trace = tmp_path / "trace.jsonl"
    monkeypatch.setenv("KEEPER_DISK_TRACE", str(trace))
    case.node.loss = "capacity"
    with pytest.raises(AssertionError, match="cannot find an unused loop device"):
        case.run()
    assert trace.is_file()
    events = [json.loads(row) for row in trace.read_text().splitlines()]
    assert events == case.ctx["fault_events"]
    assert [row["phase"] for row in events] == ["start", "infrastructure_invalid", "reservation_released"]
    assert events[1]["reason"] == "no_loop_device"
