"""Admission and completion checks for a single scheduled Keeper fault campaign."""

import json
import os
import re
import uuid
from pathlib import Path

PRIMARY = "Keeper Stress (Faults)"
RETRY = "Keeper Stress (Faults retry)"
WORKER_DIR = Path("/var/lib/keeper-stress")
DISK_ID = "write-disk-latency-fault"
RELEASED = ["start", "infrastructure_invalid", "reservation_released"]
VERIFIED = ["start", "reserved", "apply_ok", "active_ok", "active_ok", "restored", "cleanup_ok", "verified"]


def _qualified_worker(instance_id, pool):
    if not instance_id or pool not in ("primary", "alternate"):
        raise ValueError("invalid Keeper disk worker identity")
    worker = json.loads((WORKER_DIR / "worker.json").read_text())
    if worker["instance_id"] != instance_id or worker["pool"] != pool or worker["disposable"] is not True or worker["dm_delay_ms"] != 3:
        raise ValueError("unqualified Keeper disk worker")
    return {k: worker[k] for k in ("instance_id", "pool", "disposable", "dm_delay_ms")}


def require_disk_campaign(revision):
    """Revalidate the scheduled job's admission before pytest can touch a device."""
    campaign_id = os.getenv("KEEPER_DISK_CAMPAIGN_ID")
    marker = WORKER_DIR / "keeper_quarantine.jsonl"
    if not campaign_id or os.getenv("KEEPER_QUARANTINE_FILE") != str(marker) or not os.getenv("KEEPER_DISK_TRACE"):
        raise ValueError("dm_delay requires a scheduled Keeper disk campaign")
    lease = json.loads((WORKER_DIR / "campaign.json").read_text())
    if lease["campaign_id"] != campaign_id or lease["revision"] != revision or marker.exists():
        raise ValueError("stale or quarantined Keeper disk campaign")
    worker = lease["worker"]
    if _qualified_worker(worker["instance_id"], worker["pool"]) != worker:
        raise ValueError("Keeper disk worker changed during the campaign")
    return marker


def _check_pytest(report, scenario_ids, capacity_failure):
    """Require the complete default matrix, including successful fixture teardown."""
    expected = {}
    if DISK_ID not in scenario_ids or len(set(scenario_ids)) != len(scenario_ids):
        raise ValueError("invalid Keeper fault plan")
    for scenario_id in scenario_ids:
        node = f"test_scenarios.py::test_scenario[{scenario_id}[default]]"
        for phase in ("setup", "call", "teardown"):
            fail = capacity_failure and scenario_id == DISK_ID and phase == "call"
            expected[node, phase] = "failed" if fail else "passed"
    exits = []
    with report.open(encoding="utf-8") as file:
        for line in file:
            item = json.loads(line)
            kind = item["$report_type"]
            if kind == "SessionFinish":
                exits.append(item["exitstatus"])
            elif kind == "CollectReport" and item["outcome"] != "passed":
                raise ValueError("incomplete Keeper collection")
            elif kind == "TestReport":
                key = (item["nodeid"].rsplit("/", 1)[-1], item["when"])
                if key not in expected or expected.pop(key) != item["outcome"]:
                    raise ValueError(f"unexpected Keeper result for {key}")
                if item["outcome"] == "failed" and (item["longrepr"]["reprcrash"]["message"] != "AssertionError: dm_delay infrastructure invalid: cannot find an unused loop device"):
                    raise ValueError("the disk test failed outside loop allocation")
    if expected or exits != [int(capacity_failure)]:
        raise ValueError("incomplete Keeper fault campaign")


class DiskCampaign:
    def __init__(self, info, output_dir):
        self.info = info
        self.primary = info.job_name == PRIMARY
        self.identity = {"run_id": info.run_id, "run_attempt": info.run_attempt, "revision": info.sha}
        self.marker = WORKER_DIR / "keeper_quarantine.jsonl"
        self.trace = output_dir / "keeper_disk_trace.jsonl"
        self.report = output_dir / "pytest_faults.jsonl"
        self.lease = WORKER_DIR / "campaign.json"
        self.record = output_dir / "keeper_campaign.json"
        if (
            info.workflow_name != "NightlyKeeperFaults"
            or info.job_name not in (PRIMARY, RETRY)
            or info.is_local_run
            or not re.fullmatch(r"[a-f0-9]{40}", info.sha)
            or not info.instance_id
            or int(info.run_id) < 1
            or info.run_attempt < 1
        ):
            raise ValueError("missing scheduled Keeper campaign identity")

        # The runner image must be provisioned outside the checkout. A
        # generic worker, stale image or swapped pool cannot run these tests.
        worker = _qualified_worker(info.instance_id, "primary" if self.primary else "alternate")
        self.campaign_id = uuid.uuid4().hex
        campaign = {**self.identity, "worker": worker, "campaign_id": self.campaign_id}
        if not self.primary:
            upstream = json.loads((output_dir / "workflow_status.json").read_text())["keeper_stress_faults"]
            data = json.loads(upstream["outputs"]["data"])
            first = data["keeper_capacity"]
            if (
                upstream["result"] != "failure"
                or upstream["outputs"]["pipeline_status"] != "failure"
                or data.get("retry_requested") is not True
                or any(first.get(key) != value for key, value in self.identity.items())
                or first.get("reason") != "no_loop_device"
                or not first.get("instance_id")
                or first["instance_id"] == info.instance_id
                or not re.fullmatch(r"[a-f0-9]{32}", first["attempt_id"])
            ):
                raise ValueError("invalid or stale Keeper retry request")
            campaign["original_failure"] = first

        # Do not let a new checkout or an interrupted job erase this fence.
        if self.marker.exists() or self.trace.exists() or self.report.exists():
            raise ValueError("quarantined worker or stale Keeper evidence")
        with self.lease.open("x", encoding="utf-8") as file:
            json.dump(campaign, file)
        self.record.write_text(json.dumps(campaign) + "\n")

    def finish(self, scenario_ids, pytest_ok, cleanup):
        events = [json.loads(line) for line in self.trace.read_text().splitlines()]
        phases = [event["phase"] for event in events]
        if phases not in (RELEASED, VERIFIED):
            raise ValueError("incomplete Keeper disk evidence")
        start = events[0]
        if (
            start["ms"] != 3
            or start["kind"] != "dm_delay"
            or start["revision"] != self.info.sha
            or not start["run_id"].startswith(f"{DISK_ID}[default]-{self.info.sha}-")
            or not re.fullmatch(r"[a-f0-9]{32}", start["attempt_id"])
            or not start["node"]
            or any(any(event[k] != start[k] for k in ("kind", "revision", "run_id", "attempt_id", "node")) for event in events)
            or any(a["monotonic_ns"] >= b["monotonic_ns"] for a, b in zip(events, events[1:]))
        ):
            raise ValueError("inconsistent Keeper disk evidence")
        capacity_failure = phases == RELEASED
        if capacity_failure and (events[1].get("reason") != "no_loop_device" or not events[1].get("error")):
            raise ValueError("unexpected Keeper reservation failure")
        if pytest_ok == capacity_failure:
            raise ValueError("Keeper pytest verdict disagrees with disk evidence")
        _check_pytest(self.report, scenario_ids, capacity_failure)
        if self.marker.exists() or json.loads(self.lease.read_text()) != json.loads(self.record.read_text()):
            raise ValueError("Keeper worker quarantined or lease changed")
        if not cleanup():
            raise ValueError("Keeper campaign cleanup failed")
        self.lease.unlink()
        if capacity_failure and self.primary:
            # Only pass identifiers to Actions. Keep full errors in the first
            # job's failed result and phase trace, even on a successful retry.
            self.info.store_kv_data(
                "keeper_capacity",
                {
                    **self.identity,
                    "instance_id": self.info.instance_id,
                    "attempt_id": start["attempt_id"],
                    "reason": events[1]["reason"],
                },
            )
            self.info.store_kv_data("retry_requested", True)
        return capacity_failure
