"""Device-free controls for mandatory Keeper disk faults."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from keeper.faults import runner


def test_setup_error_fails_healthy_workload(monkeypatch):
    node = SimpleNamespace(name="keeper1")
    ctx = {"run_id": "mock-run", "ops": 1000, "write_p99_ms": 8}
    step = {"kind": "dm_delay", "target": "leader", "ms": 3}
    faults = runner.FaultRunner([node], node, ctx, [step], duration_s=30)

    def no_loop(*args):
        faults._stop = True
        raise RuntimeError("cannot find an unused loop device")

    monkeypatch.setattr(runner, "time", Mock(time=lambda: 0, monotonic=lambda: 0))
    monkeypatch.setattr(runner, "apply_step", no_loop)
    faults._loop()
    with pytest.raises(AssertionError, match="cannot find an unused loop device"):
        faults.stop()


class FakeNode:
    """No Docker, subprocess, filesystem, devices or network access."""

    name = "keeper1"
    stay_alive = True
    is_leader = True
    bound = False
    table = ""
    tick = 0
    loss = None

    def __init__(self):
        self.commands = []
        self.stop_clickhouse = Mock()
        self.start_clickhouse = Mock()

    def exec_in_container(self, args, **kwargs):
        cmd = args[2].removeprefix("set -euo pipefail\n")
        self.commands.append(cmd)
        if cmd.startswith("cp -a /var/lib/kdelay_") and self.loss == "copyback":
            raise RuntimeError("staging copy failed")
        if cmd.startswith("dmsetup load") and self.bound and "linear" in cmd and self.loss == "restore_table":
            raise RuntimeError("cannot restore linear mapping")
        if cmd.startswith("losetup --find"):
            if self.loss == "capacity":
                raise RuntimeError("Command [losetup] return non-zero code 1: losetup: cannot find an unused loop device\n")
            return "/dev/loop25"
        if cmd.startswith("blockdev"):
            return "8388608"
        if cmd.startswith("dmsetup create"):
            self.mapping = cmd.split()[2]
            if self.loss == "create":
                raise RuntimeError("dmsetup create failed")
        if cmd.startswith("lsblk"):
            return "7:25" if "/dev/loop" in cmd else "253:2"
        if cmd.startswith("dmsetup load"):
            self.table = cmd.split("'")[1]
        if cmd.startswith("dmsetup table"):
            return self.table.replace("/dev/loop25", "7:19" if self.loss == "backend" else "7:25")
        if cmd.startswith("mount --bind"):
            self.bound = True
            if self.loss == "bind_timeout":
                raise TimeoutError("ambiguous bind timeout")
        if cmd.startswith("umount /var/lib/clickhouse/coordination"):
            self.bound = False
        if cmd.startswith("findmnt"):
            return "253:2" if self.bound and self.loss != "mount" else "0:40"
        if cmd.startswith("python3"):
            delayed = "delay" in self.table and self.loss != "effect"
            return str([3.5 if delayed else 0.5] * 7)
        if cmd.startswith("cat /sys/dev/block"):
            tick = 0 if self.loss == "device_writes" else self.tick
            return f"0 0 0 0 {tick} 0 0"
        if cmd.startswith("dmsetup remove") and self.loss in ("cleanup", "both"):
            raise RuntimeError("cannot remove mapping")
        if cmd.startswith("dmsetup info") and self.loss == "leak":
            return self.mapping
        if cmd.startswith("tc qdisc show"):
            return "0" if self.bound else "1"
        if cmd.startswith("tc qdisc replace"):
            self.bound = True
        if cmd.startswith("tc qdisc del"):
            self.bound = False
        return ""


@pytest.fixture
def case(monkeypatch, tmp_path):
    from ci.jobs.scripts import keeper_disk_campaign as campaign
    from keeper.faults import disk

    worker = tmp_path / "fake_worker"
    worker.mkdir()
    monkeypatch.setattr(campaign, "WORKER_DIR", worker)
    info = SimpleNamespace(workflow_name="NightlyKeeperFaults", job_name=campaign.PRIMARY, run_id="123", run_attempt=1, instance_id="i-fake", sha="f" * 40, is_local_run=False)
    (worker / "worker.json").write_text(json.dumps({"instance_id": info.instance_id, "pool": "primary", "disposable": True, "dm_delay_ms": 3}))
    admitted = campaign.DiskCampaign(info, worker)
    monkeypatch.setenv("KEEPER_DISK_CAMPAIGN_ID", admitted.campaign_id)
    monkeypatch.setenv("KEEPER_QUARANTINE_FILE", str(admitted.marker))
    monkeypatch.setenv("KEEPER_DISK_TRACE", str(admitted.trace))
    node = FakeNode()
    summary = {"ops": 1000, "write_p99_ms": 8, "writes": 1000}
    ctx = {"run_id": "mock-run", "revision": info.sha, "bench_summary": summary}
    step = {"kind": "dm_delay", "on": "leader", "ms": 3, "duration_s": 300}
    faults = runner.FaultRunner([node], node, ctx, [step], duration_s=300)
    faults._cancel = Mock()
    now_ns = 0

    def now():
        nonlocal now_ns
        now_ns += 1
        return now_ns

    def wait(seconds):
        nonlocal now_ns
        now_ns += seconds * 10**9
        return False

    monkeypatch.setattr(disk, "time", Mock(monotonic_ns=now))
    faults._cancel.wait.side_effect = wait
    bench = Mock()
    bench._th = None

    def finish():
        if faults._th:
            faults._th.join(timeout=2)

    bench.stop.side_effect = finish

    def four(t, cmd):
        assert cmd == "pfev"
        t.tick += 1
        value = 0 if node.loss == "writes" else t.tick
        return f"KeeperCreateRequest\t{value}\tcreates\nKeeperSetRequest\t0\tsets"

    def leader(t):
        return t.is_leader and not (node.loss in ("leader", "both") and t.tick > 0)

    def lgif(t):
        index = 10 if node.loss == "commits" else 10 + t.tick
        if node.loss == "index_regressed" and t.tick >= 2 and not hasattr(t, "sampled_late"):
            t.sampled_late = True
        elif node.loss == "index_regressed" and t.tick >= 2:
            index = 1
        if t.start_clickhouse.call_count >= 2 and node.loss == "behind":
            index = 1
        return {
            "last_committed_log_idx": index,
            "last_log_term": t.tick if node.loss == "term" else 7,
        }

    def wait_until(cond, timeout_s, desc):
        if not cond():
            raise AssertionError(desc)

    monkeypatch.setattr(disk, "wait_until", wait_until)
    monkeypatch.setattr(disk, "mntr", lambda t: {"zk_server_state": "standalone" if t.loss == "rejoin_role" else "follower"})
    monkeypatch.setattr(disk, "four", four)
    monkeypatch.setattr(disk, "is_leader", leader)
    monkeypatch.setattr(disk, "lgif", lgif)
    monkeypatch.setattr(runner, "time", Mock())
    return SimpleNamespace(
        admitted=admitted,
        node=node,
        ctx=ctx,
        step=step,
        faults=faults,
        bench=bench,
        run=lambda: faults.run(bench),
    )


def test_valid_disk_attempt(case):
    trace = case.run()
    print("SYNTHETIC " + json.dumps(trace))
    assert trace == case.ctx["fault_events"]
    assert [ev["phase"] for ev in trace] == [
        "start",
        "reserved",
        "apply_ok",
        "active_ok",
        "active_ok",
        "restored",
        "cleanup_ok",
        "verified",
    ]
    assert len({ev["attempt_id"] for ev in trace}) == 1
    assert trace[0]["duration_s"] == 270
    assert trace[1]["device"] == "253:2"
    assert trace[2]["delta_ms"] == trace[0]["ms"] == 3
    assert trace[3]["writes"] < trace[4]["writes"]
    assert trace[-2]["restored_role"] == "follower"
    assert trace[-2]["required_index"] == trace[-2]["restored_index"] > 0
    assert trace[-1]["write_p99_ms"] == 8
    assert not case.node.bound and case.node.start_clickhouse.call_count == 2
    case.faults._cancel.wait.assert_called_once_with(270)


@pytest.mark.parametrize(
    "loss,reason",
    [
        ("capacity", "infrastructure invalid: cannot find an unused loop device"),
        ("create", "dmsetup create failed"),
        ("mount", "wrong device"),
        ("backend", "unexpected device table"),
        ("effect", "insufficient effect"),
        ("leader", "not the elected leader"),
        ("term", "Raft term changed"),
        ("writes", "increasing writes"),
        ("commits", "increasing commits"),
        ("device_writes", "increasing device_writes"),
        ("cleanup", "cleanup failed"),
        ("leak", "leaked device mapping"),
    ],
)
def test_invalid_disk_attempt(case, loss, reason):
    case.node.loss = loss
    with pytest.raises(AssertionError, match=reason):
        case.run()
    phases = [ev["phase"] for ev in case.ctx["fault_events"]]
    assert "verified" not in phases
    if loss in ("capacity", "create"):
        case.bench.start.assert_not_called()
        case.node.stop_clickhouse.assert_not_called()
        assert "infrastructure_invalid" in phases
        assert not any(cmd.startswith("dmsetup remove") for cmd in case.node.commands)
    if loss in ("cleanup", "leak"):
        assert "cleanup_failed" in phases and "cleanup_ok" not in phases


@pytest.mark.parametrize("p99", [None, 0, float("nan"), float("inf"), -1, "bad"])
def test_missing_or_invalid_write_p99(case, p99):
    case.ctx["bench_summary"]["write_p99_ms"] = p99
    with pytest.raises(AssertionError, match="write_p99_ms"):
        case.run()
    assert case.ctx["fault_events"][-1]["phase"] == "cleanup_ok"


def test_execution_and_cleanup_errors(case):
    import traceback

    case.node.loss = "both"
    with pytest.raises(AssertionError, match="cannot remove mapping") as error:
        case.run()
    assert "not the elected leader" in "".join(traceback.format_exception(error.value))


def test_bench_failure_also_joins_fault(case):
    case.node.loss = "effect"
    case.bench.stop.side_effect = RuntimeError("benchmark failed")
    with pytest.raises(ExceptionGroup) as error:
        case.run()
    assert "benchmark failed" in str(error.value.exceptions[0])
    assert "insufficient effect" in str(error.value.exceptions[1])
    assert case.faults._th is None and not case.node.bound


def test_stale_cleanup_cannot_supply_missing_handler(case, monkeypatch):
    case.ctx["fault_events"] = [{"node": "keeper1", "kind": "dm_delay", "phase": "cleanup_ok", "attempt_id": "old"}]
    monkeypatch.setattr(runner, "apply_step", lambda *args: None)
    with pytest.raises(AssertionError, match="missing dm_delay attempt"):
        case.run()


def test_missing_attempt(case):
    with pytest.raises(AssertionError, match="missing dm_delay attempt"):
        case.faults.stop()


def test_unjoined_thread_is_not_cleaned_up_concurrently(case):
    case.faults._th = Mock()
    case.faults._th.is_alive.return_value = True
    with pytest.raises(AssertionError, match="quarantine") as error:
        case.run()
    import traceback

    assert "did not terminate" in "".join(traceback.format_exception(error.value))
    assert not any(cmd.startswith("dmsetup remove") for cmd in case.node.commands)


def test_wrong_target(case):
    case.step["on"] = "followers"
    with pytest.raises(AssertionError, match="requires one elected leader"):
        case.run()
    assert not case.node.commands


def test_empty_target(case):
    case.faults.nodes = []
    with pytest.raises(AssertionError, match="requires one elected leader"):
        case.run()


def test_short_window(case):
    case.faults.duration_s = 32
    with pytest.raises(AssertionError, match="window too short"):
        case.run()


def test_early_bench_stop(case):
    case.faults._cancel.wait.side_effect = lambda _: True
    with pytest.raises(AssertionError, match="workload ended"):
        case.run()


def test_stale_attempt_identity(case):
    trace = case.run()
    trace.pop()
    trace[-1]["attempt_id"] = "old"
    with pytest.raises(AssertionError, match="stale"):
        case.faults._attempt.verify(case.ctx["bench_summary"])


def test_disabled_faults(case):
    faults = runner.FaultRunner([case.node], case.node, {}, [], duration_s=30)
    assert faults.run(case.bench) == []
    case.bench.start.assert_called_once()
    case.bench.stop.assert_called_once()
    assert not case.node.commands


def test_network_control(case, monkeypatch):
    from keeper.faults import network

    clock = Mock()
    clock.time.return_value = 0
    monkeypatch.setattr(network, "time", clock)
    step = {"kind": "netem", "on": "leader", "delay_ms": 3}
    faults = runner.FaultRunner([case.node], case.node, case.ctx, [step], duration_s=30)
    clock.monotonic.side_effect = [0, 0, 0, 30, 30, 30]
    monkeypatch.setattr(runner, "time", clock)
    case.bench.stop.side_effect = lambda: faults._th.join(timeout=2)
    assert faults.run(case.bench) == []
    assert [ev["phase"] for ev in case.ctx["fault_events"]] == [
        "start",
        "apply_ok",
        "active_ok",
        "active_ok",
        "cleanup_ok",
    ]
    assert not case.node.bound


def test_shortened_delay_is_invalid(case):
    case.faults._cancel.wait.side_effect = lambda _: False
    with pytest.raises(AssertionError, match="shorter than budget"):
        case.run()


def test_no_bench_writes(case):
    case.ctx["bench_summary"]["writes"] = 0
    with pytest.raises(AssertionError, match="benchmark writes"):
        case.run()


def test_fault_events_preserved_in_metrics(case):
    import json

    from keeper.tests.test_scenarios import _fault_event_to_metric_row

    for ev in case.run():
        row = _fault_event_to_metric_row(ev, "mock-run", {"commit_sha": "mock-sha"}, "write-disk-latency-fault", 3)
        assert row["name"] == "fault_phase" and row["node"] == "keeper1"
        assert {**json.loads(row["labels_json"]), "node": row["node"]} == ev


def test_recovery_bench_cannot_replace_missing_output(case, monkeypatch):
    from keeper.workloads import keeper_bench

    mock_path = Mock()
    mock_path.return_value.read_text.return_value = "{}"
    monkeypatch.setattr(keeper_bench, "Path", mock_path)
    monkeypatch.setattr(keeper_bench, "servers_arg", lambda *args, **kwargs: "keeper1:9181")
    case.ctx["require_original_bench"] = True
    bench = keeper_bench.KeeperBench([case.node], case.ctx, "mock.yaml", duration_s=300, replay_path=None)
    bench._wait_for_any_server = Mock()
    bench._run_bench_subprocess = Mock(return_value=("", "stdout", "stderr"))
    with pytest.raises(AssertionError, match="original keeper-bench result unavailable"):
        bench.run()
    bench._run_bench_subprocess.assert_called_once()


def test_preflight_tools_scoped_to_disk():
    from keeper.framework.core.preflight import _tools_for_faults

    disk_tools = {"dmsetup", "losetup", "findmnt", "mkfs.ext4", "fallocate", "python3"}
    assert disk_tools <= _tools_for_faults([{"kind": "dm_delay"}])
    assert not disk_tools & _tools_for_faults([])


def test_disposable_container_required(case):
    case.node.stay_alive = False
    with pytest.raises(AssertionError, match="disposable Keeper test container"):
        case.run()
    assert not case.node.commands
    case.bench.start.assert_not_called()


def test_mixed_schedule_cannot_skip_disk(case):
    case.faults.faults.append({"kind": "netem"})
    with pytest.raises(AssertionError, match="requires its own scenario"):
        case.run()
    assert not case.node.commands


def test_incorrect_request_is_rejected(case):
    case.step["ms"] = 0
    with pytest.raises(AssertionError, match="expected 3 ms"):
        case.run()
    assert not case.node.commands


def test_role_reacquired_before_workload(case, monkeypatch):
    from keeper.faults import disk

    old_four = disk.four

    def elect(node, cmd):
        if cmd == "rqld":
            node.is_leader = True
            return "Sent leadership request to leader."
        return old_four(node, cmd)

    case.node.is_leader = False
    monkeypatch.setattr(disk, "four", elect)
    assert case.run()[-1]["phase"] == "verified"
    assert case.node.is_leader


@pytest.mark.parametrize("outcome", ["timeout", "nonzero", "no_exit", "stdout_exception", "stderr_exception", "success"])
def test_original_process_required_despite_valid_json(case, outcome, monkeypatch):
    import subprocess
    from keeper.workloads import keeper_bench

    monkeypatch.setattr(keeper_bench, "servers_arg", lambda *args, **kwargs: "keeper1:9181")
    case.ctx["require_original_bench"] = True
    bench = keeper_bench.KeeperBench([case.node], case.ctx, "mock.yaml", duration_s=300, replay_path=None)
    bench._bench_base_cmd = Mock(return_value="fake-bench")
    summary = '{"ops":1000,"write_results":{"total_requests":1000,"percentiles":[{"99":8}]}}'

    def file(path):
        result = Mock()
        result.exists.return_value = True
        result.read_text.return_value = summary if path == "summary" else ""
        if outcome.endswith("_exception") and outcome.split("_")[0] in path:
            result.read_text.return_value = "Got exception while trying to run benchmark: MockFailure"
        return result

    monkeypatch.setattr(keeper_bench, "Path", file)
    run = Mock(return_value={} if outcome == "no_exit" else {"returncode": 2 if outcome == "nonzero" else 0})
    if outcome == "timeout":
        run.side_effect = subprocess.TimeoutExpired("fake-bench", 10)
    monkeypatch.setattr(keeper_bench, "host_sh", run)

    def invoke():
        return bench._run_bench_subprocess({"output": {"file": {"path": "summary"}}}, "mock-config")

    if outcome == "success":
        assert invoke()[0] == summary
    else:
        with pytest.raises(AssertionError, match="keeper-bench"):
            invoke()
    run.assert_called_once()


def test_host_exit_status_reaches_benchmark(monkeypatch):
    from unittest.mock import MagicMock
    from keeper.framework.core import util

    process = MagicMock(returncode=23)
    process.communicate.return_value = ("synthetic", "")
    popen = MagicMock()
    popen.return_value.__enter__.return_value = process
    monkeypatch.setattr(util.subprocess, "Popen", popen)
    assert util.host_sh("fake-bench", 10) == {"out": "synthetic", "returncode": 23}


def test_bench_still_running_skips_all_teardown(case):
    from keeper.workloads.keeper_bench import KeeperBench

    case.bench.ctx = case.ctx
    case.bench.duration_s = 300
    case.bench.output_json_path = "fake-bench.json"
    case.bench._th = Mock()
    case.bench._th.is_alive.return_value = True
    case.bench.stop.side_effect = lambda: KeeperBench.stop(case.bench)
    with pytest.raises(AssertionError, match="quarantine"):
        case.run()
    record = case.ctx["keeper_quarantine"]
    assert "bench thread did not terminate" in record["reasons"]
    assert record["bench_output"] == "fake-bench.json"
    assert case.node.bound and case.node.stop_clickhouse.call_count == 1
    assert not any(cmd.startswith(("umount", "dmsetup remove")) for cmd in case.node.commands)
    assert case.faults._th is None


@pytest.mark.parametrize("loss", ["restore_table", "copyback", "restart", "rejoin_role", "behind", "index_regressed"])
def test_failed_recovery_preserves_backing_and_original(case, loss):
    case.ctx["cluster"] = SimpleNamespace(instances_dir="fake-dir")
    case.node.loss = loss
    if loss == "restart":
        case.node.start_clickhouse.side_effect = [None, RuntimeError("restart failed")]
    with pytest.raises(AssertionError, match="cleanup failed"):
        case.run()
    trace = case.ctx["fault_events"]
    assert trace[-1]["phase"] == "cleanup_failed"
    assert not any(ev["phase"] in ("cleanup_ok", "verified") for ev in trace)
    record = case.ctx["keeper_quarantine"]
    assert record is case.ctx["cluster"].keeper_quarantine
    assert record["instances_dir"] == "fake-dir"
    assert record["image"].endswith("/disk.img") and record["original_copy"].endswith(".original")
    assert record["loop"] == "/dev/loop25" and record["mapping"] == trace[0]["mapping"]
    assert record["node"] == "keeper1"
    assert not any(cmd.startswith(("umount /var/lib/kdelay_", "dmsetup remove")) or "rm -f" in cmd for cmd in case.node.commands)
    if loss in ("restore_table", "copyback", "index_regressed"):
        assert not any(cmd.startswith(("mv -T", "umount")) for cmd in case.node.commands)
    else:
        assert any(cmd.startswith("mv -T") for cmd in case.node.commands)
        assert case.node.start_clickhouse.call_count == 2


def test_cleanup_marker_alone_cannot_prove_recovery(case):
    trace = case.run()
    trace.pop()
    trace[-1].pop("restored_index")
    with pytest.raises(AssertionError, match="rejoin"):
        case.faults._attempt.verify(case.ctx["bench_summary"])


@pytest.mark.parametrize("loss", [None, "behind"])
def test_worker_marker_armed_before_reserving_device(case, loss):
    marker = case.admitted.marker
    execute = case.node.exec_in_container

    def execute_when_guarded(*args, **kwargs):
        assert json.loads(marker.read_text())["phase"] == "pending_cleanup"
        return execute(*args, **kwargs)

    case.node.exec_in_container = execute_when_guarded
    case.node.loss = loss
    if loss:
        with pytest.raises(AssertionError, match="did not rejoin"):
            case.run()
        assert "image" in json.loads(marker.read_text().splitlines()[-1])
    else:
        case.run()
        assert not marker.exists()


def test_quarantine_stops_scenario_and_preserves_cluster(case, monkeypatch):
    from unittest.mock import MagicMock, mock_open
    from keeper.tests import test_scenarios as scenarios

    monkeypatch.setenv("KEEPER_CLUSTER_NAME", "mock")
    request = SimpleNamespace(config=Mock(), session=SimpleNamespace(), node=SimpleNamespace())
    request.config.getoption.side_effect = lambda name, *args: {"--seed": 3, "--faults": True}.get(name)
    cluster = SimpleNamespace(shutdown=Mock(), instances_dir="mock")
    case.ctx["cluster"] = cluster
    case.node.loss = "behind"
    monkeypatch.setattr(scenarios, "pathlib", MagicMock())
    monkeypatch.setattr(scenarios, "open", mock_open(), raising=False)
    monkeypatch.setattr(scenarios, "_setup_metrics_context", Mock(return_value=case.ctx))
    monkeypatch.setattr(scenarios, "compute_prom_config", Mock(return_value={"interval_s": 1}))
    monkeypatch.setattr(scenarios, "FaultRunner", Mock(return_value=case.faults))
    monkeypatch.setattr(scenarios, "KeeperBench", Mock(return_value=case.bench))
    for name in (
        "_ensure_clickhouse_binary_for_bench",
        "ensure_environment",
        "single_leader",
        "_get_current_leader",
        "MetricsSampler",
        "_build_bench_step",
        "ensure_default_gates",
        "_cleanup_ctx_resources",
        "_emit_fault_events_metrics",
        "_emit_derived_metrics",
        "_print_local_metrics",
        "_print_bench_debug_info",
        "_print_keeper_configs",
        "_print_manual_znode_counts",
        "shutil",
    ):
        monkeypatch.setattr(scenarios, name, Mock())
    with pytest.raises(AssertionError, match="did not rejoin"):
        scenarios.test_scenario({"id": "mock", "topology": 3, "faults": [case.step]}, lambda *a: (cluster, [case.node]), request, {"commit_sha": case.ctx["revision"]})
    assert request.session.keeper_quarantine is cluster.keeper_quarantine
    assert "quarantined" in request.session.shouldstop
    sampler = scenarios.MetricsSampler.return_value
    sampler.stop.assert_called_once()
    sampler.snapshot_stage.assert_called_once_with("pre", [case.node])
    cluster.shutdown.assert_not_called()
    scenarios.shutil.rmtree.assert_not_called()
    scenarios._cleanup_ctx_resources.assert_not_called()
    scenarios._print_keeper_configs.assert_not_called()
    scenarios._print_manual_znode_counts.assert_not_called()
    scenarios._emit_fault_events_metrics.assert_called_once()


def test_quarantined_fixture_refuses_reuse(case, monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "tests.integration.helpers.cluster", SimpleNamespace(ClickHouseCluster=Mock(), ZOOKEEPER_CONTAINERS=[]))
    from keeper.tests import conftest
    from keeper.framework.core import cluster as cluster_module

    cluster = SimpleNamespace(keeper_quarantine={"node": "mock"}, shutdown=Mock())
    builder = SimpleNamespace(cluster=cluster)
    monkeypatch.setattr(cluster_module, "shutil", Mock())
    cluster_module.ClusterBuilder.cleanup(builder)
    cluster.shutdown.assert_not_called()
    cluster_module.shutil.rmtree.assert_not_called()
    monkeypatch.setattr(conftest, "ClusterBuilder", Mock())
    request = SimpleNamespace(session=SimpleNamespace(keeper_quarantine=cluster.keeper_quarantine))
    make = conftest.cluster_factory.__wrapped__(request)
    with pytest.raises(pytest.fail.Exception, match="quarantined"):
        make("mock", 3, "default", {})
    conftest.ClusterBuilder.assert_not_called()


@pytest.mark.parametrize("phase", ["startup", "after_no_fault", "after_fault"])
def test_ci_quarantine_blocks_launch_or_prune(monkeypatch, phase):
    import runpy
    import sys
    from pathlib import Path
    from unittest.mock import MagicMock

    for name in ("info", "result", "utils", "_environment"):
        monkeypatch.setitem(sys.modules, f"praktika.{name}", MagicMock())
    job = runpy.run_path(str(Path(__file__).resolve().parents[4] / "ci/jobs/keeper_stress_job.py"))
    main = job["main"]
    env = main.__globals__
    for name in (
        "Path",
        "set_default_env",
        "_job_name",
        "_abort",
        "setup_docker",
        "_matrix_backends",
        "get_commit_sha",
        "get_branch",
        "validate_metrics_jsonl",
        "collect_failure_artifacts",
        "_add_grafana_links",
    ):
        env[name] = MagicMock()
    marker = env["QUARANTINE_FILE"] = MagicMock()
    env["set_default_env"].return_value = False
    marker.exists.side_effect = {"startup": [True], "after_no_fault": [False, True], "after_fault": [False, False, True]}[phase]
    monkeypatch.setenv("KEEPER_RUN_NO_FAULT_TESTS", "true")
    monkeypatch.setenv("KEEPER_RUN_FAULT_TESTS", "true")
    main()
    env["_abort"].assert_called_once()
    assert env["_abort"].call_args.kwargs["status"] is env["Result"].Status.ERROR
    assert str(marker) in env["_abort"].call_args.kwargs["files"]
    launches = env["Result"].from_pytest_run.call_args_list
    assert len(launches) == {"startup": 0, "after_no_fault": 1, "after_fault": 2}[phase]
    for call in launches:
        assert call.kwargs["env"]["KEEPER_QUARANTINE_FILE"] == str(marker)
    if phase == "startup":
        env["setup_docker"].assert_not_called()
    # Only the existing pre-run prune is allowed before pytest.
    assert env["Shell"].run.call_count == int(phase != "startup")
    env["collect_failure_artifacts"].assert_not_called()


def test_interrupted_bench_stop_preserves_worker(case):
    case.bench._th = Mock()
    case.bench._th.is_alive.return_value = True
    case.bench.stop.side_effect = RuntimeError("interrupted before join")
    with pytest.raises(AssertionError, match="quarantine"):
        case.run()
    assert case.node.bound and case.ctx["keeper_quarantine"]["node"] == "keeper1"
    assert case.faults._th is None


def test_ambiguous_activation_preserves_mount(case):
    case.node.loss = "bind_timeout"
    with pytest.raises(AssertionError, match="ambiguous bind timeout"):
        case.run()
    assert case.node.bound and case.ctx["keeper_quarantine"]["node"] == "keeper1"
    assert not any(cmd.startswith(("umount", "dmsetup remove")) for cmd in case.node.commands)
    case.bench.start.assert_not_called()
    case.node.start_clickhouse.assert_not_called()
