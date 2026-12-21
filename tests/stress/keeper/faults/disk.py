"""One mandatory disk delay on the elected leader of a disposable test cluster."""

import json
import math
import os
import re
import statistics
import time
import uuid
from contextlib import contextmanager

from keeper.faults.registry import register_fault
from keeper.framework.core.quarantine import guard_disk_attempt, quarantine
from keeper.framework.core.util import sh_root_strict, ts_ms, wait_until
from keeper.framework.io.probes import four, is_leader, lgif, mntr

_COORD = "/var/lib/clickhouse/coordination"

# Measure identical aligned, synchronous writes before and during the fault.
# Sample Keeper and block counters separately so these probes cannot count as
# workload writes. Run inside the target container, using the same clock for
# both endpoints of each sample.
_WRITE_PROBE = """
import json, mmap, os, tempfile, time
with tempfile.TemporaryDirectory(dir='/var/lib/clickhouse/coordination') as path:
    fd = os.open(path + '/probe', os.O_CREAT | os.O_EXCL | os.O_WRONLY |
                 os.O_DIRECT | os.O_DSYNC, 0o600)
    with mmap.mmap(-1, 4096) as block:
        os.write(fd, block)
        samples = []
        for i in range(7):
            block[0] = i + 1
            start = time.monotonic_ns()
            if os.pwrite(fd, block, 0) != len(block):
                raise IOError("short probe write")
            samples.append((time.monotonic_ns() - start) / 1e6)
        os.close(fd)
    print(json.dumps(samples))
"""


class NoLoopDevice(RuntimeError):
    """The allocator explicitly reported exhaustion before activation."""


class DiskVolume:
    """Reserve only fresh resources owned by this attempt, never a host RAM disk."""

    def __init__(self, node):
        self.node = node
        self.name = f"kdelay_{uuid.uuid4().hex}"
        self.root = f"/var/lib/{self.name}"
        self.image = f"{self.root}/disk.img"
        self.mount = f"{self.root}/mnt"
        self.staged = f"{_COORD}.{self.name}"
        self.loop = None
        self.device = None
        self.table = None
        self.observed_index = 0
        self.recovery = {}
        self.created = self.mapped = self.mounted = self.bound = self.activated = False

    def command(self, cmd, timeout=30):
        return sh_root_strict(self.node, f"set -euo pipefail\n{cmd}", timeout=timeout)["out"].strip()

    def set_delay(self, ms):
        target = f"delay {self.loop} 0 {ms} {self.loop} 0 {ms}" if ms else f"linear {self.loop} 0"
        self.command(f"dmsetup load {self.name} --table '0 {self.sectors} {target}'\ndmsetup suspend {self.name}\ndmsetup resume {self.name}")
        self.table = self.command(f"dmsetup table {self.name}")
        # The kernel can report the backing device as a path or a major:minor pair.
        fields = self.table.split()
        expected = ["0", self.sectors, *target.split()]
        normalized = [self.loop if value == self.loop_id else value for value in fields]
        if normalized != expected:
            raise AssertionError(f"unexpected device table {self.table!r}")

    def check_mount(self):
        actual = self.command(f"findmnt -rn -o MAJ:MIN -T {_COORD}/log")
        if actual != self.device or self.command(f"dmsetup table {self.name}") != self.table:
            raise AssertionError(f"coordination log on wrong device or table ({actual})")

    def _stop(self):
        # A bind mount cannot redirect already open changelog descriptors.
        self.node.stop_clickhouse()
        self.command("rc=0; pgrep -x 'clickhouse|clickhouse-server' || rc=$?; test $rc = 1")

    def reserve(self, ms):
        if not self.node.stay_alive:
            raise AssertionError("dm_delay needs a disposable Keeper test container")
        self.command(f"test -f /.dockerenv\nmkdir -m 700 {self.root}")
        self.created = True
        self.command(
            f"mkdir {self.mount}\nfallocate -l 4G {self.image}\nmkfs.ext4 -q -F -E nodiscard {self.image}",
            timeout=120,
        )
        try:
            loop = self.command(f"losetup --find --show {self.image}")
        except Exception as exc:
            # Only a definitive negative result from the allocator is
            # retryable. Never retry a timeout or ambiguous attachment.
            if re.search(r"return non-zero code 1: losetup: cannot find an unused loop device$", str(exc).strip()):
                raise NoLoopDevice("cannot find an unused loop device") from exc
            raise
        if not re.fullmatch(r"/dev/loop[0-9]+", loop):
            raise AssertionError(f"invalid loop device {loop!r}")
        self.loop = loop
        self.loop_id = self.command(f"lsblk -dnro MAJ:MIN {loop}")
        if not re.fullmatch(r"[0-9]+:[0-9]+", self.loop_id):
            raise AssertionError(f"invalid loop identity {self.loop_id!r}")
        self.sectors = self.command(f"blockdev --getsz {loop}")
        if not self.sectors.isdecimal() or int(self.sectors) <= 0:
            raise AssertionError("empty loop volume")
        self.command(f"dmsetup create {self.name} --table '0 {self.sectors} linear {loop} 0'")
        self.mapped = True
        self.command(f"dmsetup mknodes {self.name}")
        self.device = self.command(f"lsblk -dnro MAJ:MIN /dev/mapper/{self.name}")
        if not re.fullmatch(r"[0-9]+:[0-9]+", self.device):
            raise AssertionError(f"invalid device identity {self.device!r}")
        # Exercise the actual target before touching Keeper. Keep the reservation
        # through cleanup so a later allocation cannot race with another job.
        self.set_delay(ms)
        self.set_delay(0)
        self.original = self.command(f"findmnt -rn -o MAJ:MIN -T {_COORD}/log")
        if not self.original or self.original == self.device:
            raise AssertionError("invalid original coordination mount")
        self.command(f"mount -t ext4 /dev/mapper/{self.name} {self.mount}")
        self.mounted = True

    def activate(self):
        # Treat interrupted setup as unsafe. A timed-out bind may have
        # succeeded even if the command failed to return a result.
        self._stop()
        self.command(f"cp -a {_COORD}/. {self.mount}/", timeout=120)
        self.command(f"mount --bind {self.mount} {_COORD}")
        self.bound = True
        self.check_mount()
        self.activated = True
        self.node.start_clickhouse(start_wait_sec=90)
        if not is_leader(self.node):
            four(self.node, "rqld")
            wait_until(lambda: is_leader(self.node), timeout_s=30, desc="target lost leadership")

    def resources(self):
        return {
            "node": self.node.name,
            "mapping": self.name,
            "device": self.device,
            "loop": self.loop,
            "image": self.image,
            "mount": self.mount,
            "coordination": _COORD,
            "staged": self.staged,
            "original_copy": self.staged + ".original",
            "observed_index": self.observed_index,
            **self.recovery,
        }

    def release(self):
        recovery = self.recovery
        if not self.created:
            return recovery
        if self.bound:
            self.check_mount()
        if self.activated:
            required = lgif(self.node)["last_committed_log_idx"]
            recovery["required_index"] = required
            if required <= 0 or required < self.observed_index:
                raise AssertionError("missing or regressed committed index before restoring coordination")
            self._stop()
            # Stage a full copy while the source is still mounted. Never clear
            # the original tree on a partial copy or failed setup.
            staged = self.staged
            self.command(f"cp -a {self.mount} {staged}", timeout=120)
        if self.bound:
            self.command(f"umount {_COORD}")
        if self.activated:
            self.command(f"mv -T {_COORD} {staged}.original\nmv -T {staged} {_COORD} || {{ mv -T {staged}.original {_COORD}; exit 1; }}")
        if self.bound:
            restored = self.command(f"findmnt -rn -o MAJ:MIN -T {_COORD}/log")
            if restored != self.original:
                raise AssertionError("coordination mount not restored")
            self.node.start_clickhouse(start_wait_sec=90)
        if self.activated:
            # Keep both the backed volume and the original directory until
            # this exact node serves as a member at the previous commit index.
            def caught_up():
                role = mntr(self.node).get("zk_server_state")
                index = lgif(self.node).get("last_committed_log_idx")
                recovery.update(restored_index=index, restored_role=role)
                return role in ("leader", "follower") and index is not None and index >= required

            wait_until(caught_up, timeout_s=60, desc=f"{self.node.name} did not rejoin at committed index {required}")
        if self.mounted:
            self.command(f"umount {self.mount}")
        if self.mapped:
            self.command(f"dmsetup remove --retry {self.name}")
            names = self.command("dmsetup info -c --noheadings -o name").split()
            if self.name in names:
                raise AssertionError(f"leaked device mapping {self.name}")
            self.command(f"test ! -e /dev/mapper/{self.name}")
        if self.loop:
            self.command(f'test "$(losetup -n -O BACK-FILE {self.loop})" = "{self.image}"\nlosetup -d {self.loop}')
        # An empty device list is meaningful only if the query itself succeeded.
        self.command(f'loops=$(losetup -j {self.image})\ntest -z "$loops"\nrm -f {self.image}\nrmdir {self.mount} {self.root}')
        return recovery

    def latency(self):
        samples = json.loads(self.command(f"python3 - <<'PYTHON'\n{_WRITE_PROBE}\nPYTHON"))
        if len(samples) != 7 or not all(math.isfinite(x) and x > 0 for x in samples):
            raise AssertionError("invalid direct I/O samples")
        return samples

    def counters(self):
        self.check_mount()
        if not is_leader(self.node):
            raise AssertionError(f"{self.node.name} is not the elected leader")
        counts = {}
        for line in four(self.node, "pfev").splitlines():
            fields = line.split()
            if fields and fields[0] in ("KeeperCreateRequest", "KeeperSetRequest"):
                counts[fields[0]] = int(fields[1])
        log = lgif(self.node)
        self.observed_index = max(self.observed_index, log["last_committed_log_idx"])
        return {
            "term": log["last_log_term"],
            "writes": counts["KeeperCreateRequest"] + counts["KeeperSetRequest"],
            "commits": log["last_committed_log_idx"],
            "device_writes": int(self.command(f"cat /sys/dev/block/{self.device}/stat").split()[4]),
        }


class DiskAttempt:
    def __init__(self, ctx, node, step, budget_s):
        self.ctx = ctx
        self.volume = DiskVolume(node)
        self.budget_s = budget_s
        self.ms = step.get("ms", 3)
        self.identity = {
            "run_id": ctx["run_id"],
            "revision": ctx["revision"],
            "attempt_id": uuid.uuid4().hex,
            "kind": "dm_delay",
            "node": node.name,
        }
        self.events = []

    def emit(self, phase, **data):
        event = {
            **self.identity,
            "phase": phase,
            "ts": ts_ms(),
            "monotonic_ns": time.monotonic_ns(),
            **data,
        }
        self.events.append(event)
        self.ctx.setdefault("fault_events", []).append(event)
        if trace := os.getenv("KEEPER_DISK_TRACE"):
            with open(trace, "a", encoding="utf-8") as file:
                file.write(json.dumps(event) + "\n")

    @contextmanager
    def preflight(self):
        marker = guard_disk_attempt(self.ctx, **{**self.identity, **self.volume.resources()})
        self.emit("start", ms=self.ms, duration_s=self.budget_s, mapping=self.volume.name)
        try:
            try:
                self.volume.reserve(self.ms)
            except Exception as exc:
                reason = "no_loop_device" if isinstance(exc, NoLoopDevice) else "reservation_failed"
                self.emit("infrastructure_invalid", error=str(exc), reason=reason)
                raise AssertionError(f"dm_delay infrastructure invalid: {exc}") from exc
            self.emit("reserved", device=self.volume.device, loop=self.volume.loop)
            try:
                self.volume.activate()
            except BaseException as exc:
                self.emit("setup_failed", error=str(exc))
                quarantine(self.ctx, f"uncertain disk activation: {exc}", **self.volume.resources())
                raise
            yield
        finally:
            try:
                if record := self.ctx.get("keeper_quarantine"):
                    raise AssertionError(f"unsafe teardown, quarantine disposable worker after {record['reasons'][0]}")
                recovery = self.volume.release()
                if marker:
                    marker.unlink()
            except BaseException as exc:
                resources = self.volume.resources()
                quarantine(self.ctx, str(exc), attempt_id=self.identity["attempt_id"], **resources)
                self.emit("cleanup_failed", error=str(exc), resources=resources)
                raise AssertionError(f"dm_delay cleanup failed: {exc}") from exc
            self.emit("cleanup_ok" if self.volume.activated else "reservation_released", **recovery)

    def verify(self, summary):
        expected = ["start", "reserved", "apply_ok", "active_ok", "active_ok", "restored", "cleanup_ok"]
        if (
            [ev["phase"] for ev in self.events] != expected
            or any(any(ev.get(k) != v for k, v in self.identity.items()) for ev in self.events)
            or any(a["monotonic_ns"] >= b["monotonic_ns"] for a, b in zip(self.events, self.events[1:]))
        ):
            raise AssertionError("incomplete or stale dm_delay evidence")
        early, late = self.events[3:5]
        cleanup = self.events[-1]
        required = cleanup.get("required_index", 0)
        if cleanup.get("restored_role") not in ("leader", "follower") or required < late["commits"] or cleanup.get("restored_index", 0) < required:
            raise AssertionError("restored node did not rejoin at the committed index")
        if (early["when"], late["when"]) != ("early", "late") or early["role"] != "leader" or late["role"] != "leader":
            raise AssertionError("incorrect dm_delay leader evidence")
        if late["monotonic_ns"] - early["monotonic_ns"] < self.budget_s * 10**9:
            raise AssertionError("dm_delay observation shorter than budget")
        p99 = summary.get("write_p99_ms")
        if type(p99) not in (int, float) or not math.isfinite(p99) or p99 <= 0:
            raise AssertionError(f"dm_delay requires a measured write_p99_ms, got {p99!r}")
        if summary.get("writes", 0) <= 0:
            raise AssertionError("dm_delay requires benchmark writes")
        self.emit("verified", write_p99_ms=p99, writes=summary["writes"])


@register_fault("dm_delay")
def _f_dm_delay(ctx, nodes, leader, step):
    attempt = step["_attempt"]
    volume = attempt.volume
    if leader is not volume.node or not is_leader(leader):
        raise AssertionError("dm_delay target is not the elected leader")
    volume.check_mount()
    baseline = volume.latency()
    try:
        volume.set_delay(attempt.ms)
        volume.check_mount()
        delayed = volume.latency()
        delta = statistics.median(delayed) - statistics.median(baseline)
        attempt.emit("apply_ok", role="leader", table=volume.table, baseline_ms=baseline, delayed_ms=delayed, delta_ms=delta)
        # Allow kernel timer quantization. A loaded table alone proves no effect.
        if delta < attempt.ms / 2:
            raise AssertionError(f"dm_delay has insufficient effect ({delta:.3f} ms)")
        early = volume.counters()
        attempt.emit("active_ok", when="early", role="leader", **early)
        if step["_cancel"].wait(attempt.budget_s):
            raise AssertionError("workload ended before the delay interval completed")
        late = volume.counters()
        if late["term"] != early["term"]:
            raise AssertionError("Raft term changed during dm_delay")
        for key in ("writes", "commits", "device_writes"):
            if late[key] <= early[key]:
                raise AssertionError(f"dm_delay did not overlap increasing {key}")
        attempt.emit("active_ok", when="late", role="leader", **late)
    finally:
        if ctx.get("keeper_quarantine"):
            raise AssertionError("unsafe to change mapping on quarantined worker")
        try:
            volume.set_delay(0)
            volume.check_mount()
        except BaseException:
            quarantine(ctx, "cannot verify restoration of the linear mapping", **volume.resources())
            raise
        attempt.emit("restored", table=volume.table)
    return attempt
