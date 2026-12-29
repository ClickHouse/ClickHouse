"""Device-free checks for the scheduled Keeper disk campaign and its one retry."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

from ci.jobs import keeper_stress_job as job
from ci.jobs.scripts import keeper_disk_campaign as disk

pytest_plugins = ["keeper.unit.test_disk_evidence"]


def test_direct_disk_scenario_refuses_before_cluster_start(case, monkeypatch):
    from keeper.tests import test_scenarios

    monkeypatch.delenv("KEEPER_DISK_CAMPAIGN_ID", raising=False)
    monkeypatch.setattr(test_scenarios, "_ensure_clickhouse_binary_for_bench", Mock())
    cluster_factory = Mock(side_effect=AssertionError("unexpected cluster launch"))
    request = SimpleNamespace(config=Mock())
    request.config.getoption.side_effect = lambda name: {"--seed": 1, "--faults": True}[name]
    with pytest.raises(ValueError, match="scheduled Keeper disk campaign"):
        test_scenarios.test_scenario({"id": disk.DISK_ID, "faults": [case.step]}, cluster_factory, request, {})
    cluster_factory.assert_not_called()


@pytest.mark.parametrize("missing", ["KEEPER_DISK_CAMPAIGN_ID", "KEEPER_QUARANTINE_FILE", "KEEPER_DISK_TRACE"])
def test_unqualified_attempt_never_reserves_devices(case, monkeypatch, missing):
    monkeypatch.delenv(missing, raising=False)
    with pytest.raises(ValueError, match="scheduled Keeper disk campaign"):
        case.run()
    assert case.node.commands == []
    case.node.stop_clickhouse.assert_not_called()
    case.bench.start.assert_not_called()


@pytest.mark.parametrize("change", ["marker", "lease", "worker", "revision", "campaign", "quarantine"])
def test_revalidate_campaign_before_reservation(case, monkeypatch, change):
    admitted = case.admitted
    if change == "marker":
        monkeypatch.setenv("KEEPER_QUARANTINE_FILE", "checkout-local.jsonl")
    elif change == "lease":
        admitted.lease.unlink()
    elif change == "worker":
        worker_path = disk.WORKER_DIR / "worker.json"
        worker = json.loads(worker_path.read_text())
        worker["disposable"] = False
        worker_path.write_text(json.dumps(worker))
    elif change == "revision":
        case.ctx["revision"] = "0" * 40
    elif change == "campaign":
        monkeypatch.setenv("KEEPER_DISK_CAMPAIGN_ID", "0" * 32)
    elif change == "quarantine":
        admitted.marker.write_text("pending")
    with pytest.raises((ValueError, FileNotFoundError)):
        case.run()
    assert case.node.commands == []
    case.bench.start.assert_not_called()
    if change == "quarantine":
        assert admitted.marker.read_text() == "pending"


def test_scheduled_faults_have_a_conditional_alternate():
    workflow = yaml.safe_load(Path(".github/workflows/nightly_keeper_faults.yml").read_text())
    jobs = workflow["jobs"]
    primary = jobs["keeper_stress_faults"]
    assert "keeper_stress_faults_retry" in jobs
    retry = jobs["keeper_stress_faults_retry"]
    assert primary["runs-on"] == ["self-hosted", "keeper-disk-primary"]
    assert retry["runs-on"] == ["self-hosted", "keeper-disk-alternate"]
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


@pytest.fixture
def scheduled(tmp_path, monkeypatch):
    worker_dir = tmp_path / "host"
    worker_dir.mkdir()
    monkeypatch.setattr(disk, "WORKER_DIR", worker_dir)
    outputs = {}
    info = SimpleNamespace(
        workflow_name="NightlyKeeperFaults",
        job_name=disk.PRIMARY,
        run_id="9765",
        run_attempt=1,
        instance_id="i-first",
        sha="f" * 40,
        is_local_run=False,
        store_kv_data=outputs.__setitem__,
    )
    worker = {"instance_id": info.instance_id, "disposable": True, "pool": "primary", "dm_delay_ms": 3}

    def start():
        (worker_dir / "worker.json").write_text(json.dumps(worker))
        admitted = disk.DiskCampaign(info, tmp_path)
        monkeypatch.setenv("KEEPER_DISK_CAMPAIGN_ID", admitted.campaign_id)
        monkeypatch.setenv("KEEPER_QUARANTINE_FILE", str(admitted.marker))
        return admitted

    def alternate():
        info.job_name = disk.RETRY
        info.instance_id = "i-second"
        worker.update(instance_id=info.instance_id, pool="alternate")
        request = {
            "retry_requested": True,
            "keeper_capacity": {
                "run_id": info.run_id,
                "run_attempt": 1,
                "revision": info.sha,
                "instance_id": "i-first",
                "attempt_id": "1" * 32,
                "reason": "no_loop_device",
            },
        }
        return request

    def handoff(request):
        failure = {"result": "failure", "outputs": {"pipeline_status": "failure", "data": json.dumps(request)}}
        (tmp_path / "workflow_status.json").write_text(json.dumps({"keeper_stress_faults": failure}))

    return SimpleNamespace(
        start=start,
        info=info,
        worker=worker,
        outputs=outputs,
        alternate=alternate,
        handoff=handoff,
        plan=job._load_all_scenario_ids(True, False),
    )


def _reports(case, monkeypatch, trace, report, plan, capacity):
    monkeypatch.setenv("KEEPER_DISK_TRACE", str(trace))
    case.ctx.update(run_id=f"{disk.DISK_ID}[default]-{'f' * 40}-a123abc0", revision="f" * 40)
    case.faults.duration_s = 1200
    if capacity:
        case.node.loss = "capacity"
        with pytest.raises(AssertionError, match="cannot find an unused loop device") as error:
            case.run()
    else:
        case.run()
    rows = []
    for sid in plan:
        for phase in ("setup", "call", "teardown"):
            row = {
                "$report_type": "TestReport",
                "nodeid": f"tests/stress/keeper/tests/test_scenarios.py::test_scenario[{sid}[default]]",
                "when": phase,
                "outcome": "passed",
            }
            if capacity and sid == disk.DISK_ID and phase == "call":
                row.update(outcome="failed", longrepr={"reprcrash": {"message": f"AssertionError: {error.value}"}})
            rows.append(row)
    rows.append({"$report_type": "SessionFinish", "exitstatus": int(capacity)})
    report.write_text("".join(json.dumps(row) + "\n" for row in rows))
    return rows


@pytest.mark.parametrize("alternate", [False, True])
@pytest.mark.parametrize("capacity", [False, True])
def test_one_retry_only_for_clean_capacity_loss(case, scheduled, monkeypatch, alternate, capacity):
    if alternate:
        scheduled.handoff(scheduled.alternate())
    campaign = scheduled.start()
    _reports(case, monkeypatch, campaign.trace, campaign.report, scheduled.plan, capacity)
    cleanup = Mock(return_value=True)
    assert campaign.finish(scheduled.plan, not capacity, cleanup) == capacity
    cleanup.assert_called_once()
    assert not campaign.lease.exists()
    if capacity and not alternate:
        assert scheduled.outputs["retry_requested"] is True
        assert scheduled.outputs["keeper_capacity"]["attempt_id"] == case.ctx["fault_events"][0]["attempt_id"]
        assert scheduled.outputs["keeper_capacity"]["instance_id"] == scheduled.info.instance_id
        print("SYNTHETIC CAPACITY", json.dumps(scheduled.outputs))
    else:
        assert scheduled.outputs == {}


@pytest.mark.parametrize("wrong", ["instance_id", "revision", "run_attempt", "run_id", "reason", "missing_flag"])
def test_refuse_wrong_worker_or_stale_retry(scheduled, wrong):
    data = scheduled.alternate()
    if wrong == "missing_flag":
        data.pop("retry_requested")
    else:
        data["keeper_capacity"][wrong] = "i-second"
    scheduled.handoff(data)
    with pytest.raises(ValueError, match="invalid or stale"):
        scheduled.start()


@pytest.mark.parametrize("change", [{"instance_id": "other"}, {"pool": "other"}, {"dm_delay_ms": 5}, {"disposable": False}])
def test_worker_qualification_is_required(scheduled, change):
    scheduled.worker.update(change)
    with pytest.raises(ValueError, match="unqualified"):
        scheduled.start()


def test_interrupted_campaign_survives_checkout_cleanup(scheduled, tmp_path):
    started = scheduled.start()
    fresh = tmp_path / "new_checkout"
    fresh.mkdir()
    with pytest.raises(FileExistsError):
        disk.DiskCampaign(scheduled.info, fresh)
    assert json.loads(started.lease.read_text())["worker"] == scheduled.worker


@pytest.mark.parametrize("loss", ["truncated", "other_failure", "teardown", "wrong_error", "stale", "no_cleanup", "quarantine", "bad_verdict", "other_reservation", "prune_failure", "foreign_lease"])
def test_incomplete_or_unsafe_campaign_cannot_request_retry(case, scheduled, monkeypatch, loss):
    campaign = scheduled.start()
    rows = _reports(case, monkeypatch, campaign.trace, campaign.report, scheduled.plan, True)
    events = case.ctx["fault_events"]
    if loss == "truncated":
        rows.pop()
    elif loss == "other_failure":
        rows[1]["outcome"] = "failed"
    elif loss == "teardown":
        rows[-2]["outcome"] = "failed"
    elif loss == "wrong_error":
        rows[-3]["longrepr"]["reprcrash"]["message"] = "AssertionError: wrong leader"
    elif loss == "stale":
        events[-1]["attempt_id"] = "0" * 32
    elif loss == "no_cleanup":
        events.pop()
    elif loss == "quarantine":
        campaign.marker.touch()
    elif loss == "foreign_lease":
        campaign.lease.write_text("{}")
    elif loss == "other_reservation":
        events[1]["reason"] = "reservation_failed"
    campaign.trace.write_text("".join(json.dumps(row) + "\n" for row in events))
    campaign.report.write_text("".join(json.dumps(row) + "\n" for row in rows))
    cleanup = Mock(return_value=False)
    with pytest.raises(ValueError):
        campaign.finish(scheduled.plan, loss == "bad_verdict", cleanup)
    assert cleanup.call_count == int(loss == "prune_failure")
    assert campaign.lease.exists()
    assert scheduled.outputs == {}


def test_ci_capacity_failure_preserves_original_result(case, scheduled, monkeypatch, tmp_path):
    temp = tmp_path / "ci/tmp"
    temp.mkdir(parents=True)
    (temp / "clickhouse").touch()
    (disk.WORKER_DIR / "worker.json").write_text(json.dumps(scheduled.worker))
    monkeypatch.setattr(job, "TEMP_DIR", str(temp))
    monkeypatch.setattr(job, "Info", lambda: scheduled.info)
    monkeypatch.setattr(job, "_job_name", lambda: disk.PRIMARY)
    monkeypatch.setattr(job, "get_branch", lambda _: "master")
    monkeypatch.setattr(job, "setup_docker", Mock(return_value=True))
    monkeypatch.setattr(job, "Shell", Mock())
    monkeypatch.setattr(job, "Utils", Mock(cwd=lambda: str(tmp_path)))
    monkeypatch.setattr(job, "collect_failure_artifacts", Mock(return_value=[]))
    monkeypatch.setattr(job, "_abort", Mock())
    monkeypatch.setattr(job, "Result", Mock())
    monkeypatch.setattr(job, "set_default_env", Mock(return_value=False))
    monkeypatch.setenv("KEEPER_RUN_FAULT_TESTS", "true")
    monkeypatch.setenv("KEEPER_RUN_NO_FAULT_TESTS", "false")

    def mock_pytest(*, env, pytest_report_file, **kwargs):
        trace = Path(env["KEEPER_DISK_TRACE"])
        assert env["KEEPER_SEED"] == scheduled.info.run_id
        assert Path(env["KEEPER_QUARANTINE_FILE"]).parent == disk.WORKER_DIR
        monkeypatch.setenv("KEEPER_DISK_CAMPAIGN_ID", env["KEEPER_DISK_CAMPAIGN_ID"])
        monkeypatch.setenv("KEEPER_QUARANTINE_FILE", env["KEEPER_QUARANTINE_FILE"])
        _reports(case, monkeypatch, trace, Path(pytest_report_file), scheduled.plan, True)
        Path(env["KEEPER_METRICS_FILE"]).write_text("".join(json.dumps({"name": name, "source": "bench"}) + "\n" for name in job._REQUIRED_BENCH_METRICS))
        return Mock(is_ok=lambda: False)

    job.Result.from_pytest_run.side_effect = mock_pytest
    job.main()
    job._abort.assert_called_once()
    verdict = job._abort.call_args.kwargs
    assert verdict["status"] is job.Result.Status.ERROR
    assert "infrastructure invalid" in verdict["info"]
    assert str(temp / "keeper_disk_trace.jsonl") in verdict["files"]
    assert scheduled.outputs["retry_requested"] is True


@pytest.mark.parametrize("outcome", ["failed", "empty", "passed"])
def test_pr_runs_device_free_suite_before_docker(monkeypatch, tmp_path, outcome):
    monkeypatch.setattr(job, "Info", lambda: SimpleNamespace(pr_number=10, workflow_name="PR"))
    monkeypatch.setattr(job, "_job_name", lambda: "Keeper Stress Tests (PR)")
    monkeypatch.setattr(job, "TEMP_DIR", str(tmp_path))
    monkeypatch.setattr(job, "QUARANTINE_FILE", tmp_path / "marker")
    monkeypatch.setattr(job, "Result", Mock())
    monkeypatch.setattr(job, "Shell", Mock())
    monkeypatch.setattr(job, "_abort", Mock())
    monkeypatch.setattr(job, "setup_docker", Mock(return_value=False))
    monkeypatch.delenv("KEEPER_JOB_TYPE", raising=False)
    result = job.Result.from_pytest_run.return_value
    result.is_ok.return_value = outcome != "failed"
    result.status = job.Result.Status.OK if outcome != "failed" else job.Result.Status.FAIL
    result.results = [] if outcome == "empty" else [Mock()]
    job.main()
    job.Result.from_pytest_run.assert_called_once()
    command = job.Result.from_pytest_run.call_args.kwargs
    assert "tests/stress/keeper/unit" in command["command"]
    assert "--noconftest" in command["command"]
    assert command["pytest_report_file"] == str(tmp_path / "pytest_unit.jsonl")
    assert job.setup_docker.call_count == int(outcome == "passed")
    assert job._abort.call_args.args[1] == [result]
    if outcome != "failed":
        assert job._abort.call_args.kwargs["status"] is job.Result.Status.ERROR
    job.Shell.run.assert_not_called()
