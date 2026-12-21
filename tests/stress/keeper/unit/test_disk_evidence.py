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
