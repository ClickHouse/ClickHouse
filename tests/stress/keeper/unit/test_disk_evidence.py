"""Device-free controls for mandatory Keeper disk faults."""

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
        if cmd.startswith("losetup --find"):
            if self.loss == "capacity":
                raise RuntimeError("cannot find an unused loop device")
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
def case(monkeypatch):
    from keeper.faults import disk

    node = FakeNode()
    summary = {"ops": 1000, "write_p99_ms": 8, "writes": 1000}
    ctx = {"run_id": "mock-run", "revision": "mock-sha", "bench_summary": summary}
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
        return {
            "last_committed_log_idx": 0 if node.loss == "commits" else t.tick,
            "last_log_term": t.tick if node.loss == "term" else 7,
        }

    monkeypatch.setattr(disk, "four", four)
    monkeypatch.setattr(disk, "is_leader", leader)
    monkeypatch.setattr(disk, "lgif", lgif)
    monkeypatch.setattr(runner, "time", Mock())
    return SimpleNamespace(
        node=node,
        ctx=ctx,
        step=step,
        faults=faults,
        bench=bench,
        run=lambda: faults.run(bench),
    )


def test_valid_disk_attempt(case):
    import json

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
