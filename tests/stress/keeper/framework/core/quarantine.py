"""Preserve an unsafe worker for inspection across runner, pytest and CI teardown."""

import json
import os
from pathlib import Path

from ci.jobs.scripts.keeper_disk_campaign import require_disk_campaign


def quarantine(ctx, reason, **resources):
    cluster = ctx.get("cluster")
    record = ctx.setdefault(
        "keeper_quarantine",
        {
            "run_id": ctx.get("run_id"),
            "revision": ctx.get("revision"),
            "cluster": os.getenv("KEEPER_CLUSTER_NAME"),
            "reasons": [],
        },
    )
    record["reasons"].append(reason)
    record.update(resources)
    if cluster is not None:
        cluster.keeper_quarantine = record
        record["instances_dir"] = str(getattr(cluster, "instances_dir", ""))
    line = json.dumps(record, sort_keys=True)
    print(f"[keeper][quarantine] {line}", flush=True)
    marker = os.getenv("KEEPER_QUARANTINE_FILE")
    if marker:
        try:
            with Path(marker).open("a", encoding="utf-8") as file:
                file.write(line + "\n")
        except OSError as exc:
            print(f"[keeper][quarantine] failed to write worker marker: {exc}", flush=True)


def worker_quarantined():
    marker = os.getenv("KEEPER_QUARANTINE_FILE")
    return bool(marker and Path(marker).exists())


def guard_disk_attempt(ctx, **resources):
    """Leave a marker on interrupted pytest or teardown. Only its owner removes it."""
    path = require_disk_campaign(ctx["revision"])
    try:
        with path.open("x", encoding="utf-8") as file:
            file.write(json.dumps({**resources, "phase": "pending_cleanup"}) + "\n")
    except OSError as exc:
        quarantine(ctx, f"cannot reserve worker marker: {exc}", **resources)
        raise
    return path
