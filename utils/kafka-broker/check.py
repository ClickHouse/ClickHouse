#!/usr/bin/env python3
"""Checks the Kafka endpoint of a ClickHouse binary.

    check.py contract --binary build/programs/clickhouse              exact protocol tests, about 30 s
    check.py faults   --binary build/programs/clickhouse              fault scenarios under load, in parallel
    check.py faults   --binary build_tsan/programs/clickhouse --slow 5
    check.py perf     --binary NEW --baseline OLD                     paired comparison, alone on the machine

`--only a,b` selects tests. Exit code 1 if anything failed, 2 if `perf` is inconclusive. Needs only Python and `clang++`.
Sanitizer reports, logical errors and fatal messages in the logs of any server fail the test.
"""
import argparse
import json
import re
import subprocess
import sys
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import cluster
import contract
import faults
import groups  # noqa: F401, adds its tests to the contract
import perf

BAD_LOG = re.compile(r"Sanitizer|<Fatal>|LOGICAL_ERROR|Logical error|runtime error:")


def run(name, function, binary, subnet, reports):
    """Runs a test in a separate process group of servers and looks into their logs afterwards."""
    clusters = []

    def make(**options):
        c = cluster.Cluster(binary, subnet, **options)
        c.keep = True
        clusters.append(c)
        return c

    start, detail, ok = time.monotonic(), None, True
    try:
        detail = function(make)
    except BaseException as error:  # noqa: BLE001
        ok = False
        lines = [f for f in traceback.extract_tb(error.__traceback__) if f.filename.endswith(("contract.py", "groups.py", "faults.py"))]
        detail = f"{type(error).__name__}: {error}\n{lines[-1].name}:{lines[-1].lineno}: {lines[-1].line}" \
            if lines and isinstance(error, (AssertionError, RuntimeError)) \
            else traceback.format_exc()
    for c in clusters:
        for process in c.keepers + c.replicas:
            for line in process.log.read_text(errors="replace").splitlines() if process.log.exists() else ():
                if BAD_LOG.search(line):
                    ok = False
                    detail = f"{process.name}: {line[:600]}" if not isinstance(detail, str) else detail + f"\n{process.name}: {line[:600]}"
                    break
        c.keep = not ok
        if ok:
            c.__exit__()
        else:
            detail = f"{detail}\nLogs: {c.scratch}"
    result = {"test": name, "ok": ok, "seconds": round(time.monotonic() - start, 1), "detail": detail}
    print(json.dumps(result), flush=True)
    reports.append(result)


def left_behind():
    """Processes that outlived their test. They would distort whatever runs next."""
    result = cluster.running(*(str(x) for x in cluster.SCRATCHES), *(f"127.0.{x}." for x in cluster.SUBNETS))
    if result:
        print(json.dumps({"left_behind": result}), flush=True)
    return result


def contract_test(function):
    def call(make):
        with make(**function.cluster_options) as c:
            function(c)
    return call


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("tier", choices=("contract", "faults", "perf"))
    parser.add_argument("--binary", required=True)
    parser.add_argument("--baseline", help="the binary to compare with in `perf`")
    parser.add_argument("--only", default="")
    parser.add_argument("--slow", type=int, default=1, help="longer load and timeouts, for sanitizer builds")
    parser.add_argument("--plain", action="store_true", help="producers without idempotence")
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--subnet", type=int, default=160)
    args = parser.parse_args()
    cluster.build_load()
    cluster.build_chat()
    faults.IDEMPOTENT = not args.plain
    if args.tier == "perf":
        # What has just ended can still write to the disk for a while.
        for _ in range(30):
            busy = cluster.busy_cores()
            if busy <= 1.5:
                break
        else:
            sys.exit(f"Other processes use {busy:.1f} cores, so the numbers would mean nothing. Look at `top`.")
        code = perf.compare(cluster.Cluster, args.baseline, args.binary, args.subnet, args.only.split(",") if args.only else ())
        return 1 if left_behind() else code
    if args.tier == "contract":
        tests = {f.__name__: contract_test(f) for f in contract.TESTS}
    else:
        tests = {name: (lambda make, f=f: f(make, args.slow)) for name, f in faults.SCENARIOS.items()}
    only = [x for x in args.only.split(",") if x]
    assert set(only) <= set(tests), f"Unknown tests {set(only) - set(tests)}, known: {list(tests)}"
    selected = {k: v for k, v in tests.items() if not only or k in only}
    reports = []
    with ThreadPoolExecutor(args.jobs) as pool:
        for i, (name, function) in enumerate(selected.items()):
            pool.submit(run, name, function, args.binary, args.subnet + i, reports)
    failed = [r["test"] for r in reports if not r["ok"]]
    print(json.dumps({"passed": len(reports) - len(failed), "failed": failed}))
    return 1 if left_behind() or failed or len(reports) != len(selected) else 0


if __name__ == "__main__":
    sys.exit(main())
