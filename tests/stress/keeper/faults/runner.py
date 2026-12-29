"""Run background faults and reconcile mandatory disk evidence on the pytest thread."""

import copy
import random
import threading
import time
from contextlib import nullcontext

from keeper.faults.base import apply_step
from keeper.faults.disk import DiskAttempt
from keeper.framework.core.preflight import _fault_kinds
from keeper.framework.core.quarantine import quarantine
from keeper.framework.core.settings import DEFAULT_FAULT_DURATION_S

_WARMUP_S = 10


class FaultRunner:
    def __init__(self, nodes, leader, ctx, faults, duration_s, seed=None):
        self.nodes = nodes
        self.leader = leader
        self.ctx = ctx
        self.faults = faults or []
        self.duration_s = 120 if duration_s is None else int(duration_s)
        self.seed = seed
        self._th = None
        self._stop = False
        self._cancel = threading.Event()
        self._error = None
        self._result = None
        self._attempt = None
        self._disk = "dm_delay" in _fault_kinds(self.faults)

    def _plan_disk(self):
        # The disk scenario declares one mandatory attempt. Do not select
        # randomly or silently skip a target in a mixed or nested schedule.
        step = self.faults[0]
        if len(self.faults) != 1 or step.get("kind") != "dm_delay":
            raise AssertionError("dm_delay requires its own scenario")
        if step.get("on", "leader") != "leader" or not self.leader or self.leader not in self.nodes:
            raise AssertionError("dm_delay requires one elected leader")
        if type(step.get("ms", 3)) is not int or step.get("ms", 3) != 3:
            raise AssertionError("expected 3 ms dm_delay")
        # KeeperBench ends 10 s early. Leave another 10 s for measurement.
        budget_s = min(int(step.get("duration_s", DEFAULT_FAULT_DURATION_S)), self.duration_s - _WARMUP_S - 20)
        if budget_s < 4:
            raise AssertionError("dm_delay observation window too short")
        return DiskAttempt(self.ctx, self.leader, step, budget_s)

    def run(self, bench):
        """Reserve disk resources before the workload and join even on failure."""
        if self._disk:
            self._attempt = self._plan_disk()
            self.ctx["require_original_bench"] = True
        with self._attempt.preflight() if self._disk else nullcontext():
            errors = []
            try:
                bench.start()
                if self.faults:
                    time.sleep(_WARMUP_S)
                    self.start()
            finally:
                try:
                    bench.stop()
                except Exception as exc:
                    errors.append(exc)
                finally:
                    # An interrupted workload stop can fail before reaching its join.
                    thread = getattr(bench, "_th", None)
                    if thread and thread.is_alive() and not self.ctx.get("keeper_quarantine"):
                        quarantine(self.ctx, "bench thread did not terminate")
                        errors.append(AssertionError("bench thread still running after stop"))
                    try:
                        self.stop()
                    except Exception as exc:
                        errors.append(exc)
                if len(errors) == 1:
                    raise errors[0]
                if errors:
                    raise ExceptionGroup("workload and fault execution failed", errors)
        if self._disk:
            self._attempt.verify(self.ctx.get("bench_summary") or {})
            return self._attempt.events
        return []

    def _loop(self):
        if self._disk:
            try:
                step = {**self.faults[0], "_attempt": self._attempt, "_cancel": self._cancel}
                self._result = apply_step(step, self.nodes, self.leader, self.ctx)
            except Exception as exc:
                self._error = exc
                if self._attempt:
                    self._attempt.emit("execution_failed", error=str(exc))
            return

        rnd = random.Random(self.seed) if self.seed is not None else random
        deadline = time.monotonic() + self.duration_s
        while self.faults and not self._stop and time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            fault = rnd.choice(self.faults)
            if not isinstance(fault, dict):
                continue
            budget = int(max(1, min(DEFAULT_FAULT_DURATION_S, remaining)))
            step = copy.deepcopy(fault)
            step.update(duration_s=budget, seconds=budget)
            started = time.monotonic()
            try:
                apply_step(step, self.nodes, self.leader, self.ctx)
            except Exception as exc:
                print(f"[keeper][fault-runner] error executing fault {step.get('kind', 'unknown')}: {exc}")
            self._cancel.wait(max(0, min(started + budget, deadline) - time.monotonic()))

    def start(self):
        if self._th:
            return
        self._stop = False
        self._cancel.clear()
        self._th = threading.Thread(target=self._loop, daemon=True, name="faults")
        self._th.start()

    def stop(self):
        self._stop = True
        self._cancel.set()
        if self._th:
            try:
                self._th.join(timeout=90)
            finally:
                if self._th.is_alive():
                    quarantine(self.ctx, "fault thread did not terminate")
                    raise AssertionError("fault thread did not terminate within 90s after stop()")
            self._th = None
        if self._error:
            raise AssertionError(f"dm_delay execution failed: {self._error}") from self._error
        if self._disk and (not self._result or self._result is not self._attempt):
            raise AssertionError("missing dm_delay attempt")
