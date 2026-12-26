#!/usr/bin/env python3
"""Tell whether a slowdown that the confirmation rerun reproduced is explained by the placement of the code:
the two servers execute the same machine code and do the same work, and one of them needs more CPU cycles for it,
because the linker put the functions at other addresses (other alignment of loops and branch targets, other
neighbours in the instruction cache and in the branch predictor). Such a change is not a property of the
tested commit: the next unrelated change moves the functions again.

The verdict is `placement` only when all of these hold, and `not placement` or `undetermined` otherwise:

1. The same work. The retired instructions and the retired branches of the query are the same on both
   servers, in runs that each count one of them and nothing else, so that it is exact: a machine can have
   fewer free counters than there are counters here.
2. The slowdown is CPU cycles: the extra cycles are at least half of the extra time. (The cycles of all
   threads against the time of the client: when the slower code runs in several threads at once, the time
   grows by less than the cycles do, and never by more.)
   Where the machine has the counters of stalled cycles (aarch64), at least half of the extra cycles are stalls
   of the front end: a change of the data layout stalls the back end instead.
3. The same code. The functions where the CPU profiler finds the query have the same machine code in both
   executables, apart from the fields that depend on addresses, whose targets are checked to be the same (see
   `elf_code_compare.py`), and so do those where the samples are that the right server has more than the left
   one, for the same number of runs of the query. Such a function takes the time on both servers: the samples
   that one server has in it far beyond those of the other one (see `ONE_SIDED_RATIO`) are of a query that
   runs other code, and count as samples outside. A function is paired with the function of the same name
   in the other executable; if several functions have the name (functions that are local to their files), with
   the one that the same direct call of a caller with identical code leads to, which the stacks of the samples
   show, and without such a call it does not count as identical.

What it cannot see: a change that keeps the code of the hot functions and the number of instructions, but makes
the same code slower through the data (other sizes of buffers, other alignment of allocations). On aarch64 the
front-end condition excludes it; on x86-64 nothing does.

The input is made by `perf.py --code-placement-runs` (see there) in the reruns of `confirm_changes` in `compare.sh`:

    code_placement.py collect --confirm-dir <dir> --stack-placement <N> --port <left> <right>
        Reads from the two running servers the counters and the CPU samples of the runs listed in
        `<dir>/*-raw-<N>.tsv` and appends them to `<dir>/code-placement-runs.tsv` and
        `<dir>/code-placement-samples.tsv`.

    code_placement.py verdict --confirm-dir <dir> --binary <left> <right>
        For every slowdown that the rerun reproduced, writes a row `test, query index, verdict, summary` to
        `<dir>/code-placement.tsv` and the evidence to `<dir>/code-placement-details.txt`.

A query without a row keeps the verdict of the rerun: every failure here leaves the slowdown blocking.
"""

import argparse
import csv
import glob
import json
import math
import os
import re
import statistics
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import elf_code_compare  # noqa: E402  pylint: disable=wrong-import-position

# Keep in sync with `CODE_PLACEMENT_COUNTERS` in tests/performance/scripts/perf.py.
COUNTERS = [
    "PerfInstructions",
    "PerfCPUCycles",
    "PerfBranchInstructions",
    "PerfBranchMisses",
    "PerfStalledCyclesFrontend",
    "PerfStalledCyclesBackend",
]
RUN_ID = re.compile(r"^([A-Za-z0-9_-]+)\.query(\d+)\.(Perf[A-Za-z]+|cpu)(\d+)\.[0-9a-f]+$")
SIDES = ("left", "right")

# Instructions and branches of the two servers may differ by this much. The counts of a query repeat within
# 0.1-0.3%, and a change of the code that matters for the time moves them further than this.
SAME_WORK_TOLERANCE = 0.01
# The extra cycles, as CPU time, are at least this share of the extra client time.
CYCLES_SHARE_OF_SLOWDOWN = 0.5
# The share of the stalls of the front end in the extra cycles, where the machine counts them.
FRONT_END_SHARE_OF_EXTRA_CYCLES = 0.5
# Samples outside of functions with identical code (changed, absent in the other executable, or not in the
# executable at all) may be this share of all samples of either server, and this share of the extra samples:
# of what the right server has more than the left one in all, for the same number of runs of the query.
CHANGED_SHARE_LIMIT = 0.02
CHANGED_EXTRA_LIMIT = 0.10
# A function with identical code can take several times more cycles at another address (3.5 times was seen in
# small functions), not an order of magnitude more. What a function has on one server beyond this many times
# its samples on the other one, and beyond this many standard deviations of the noise of counting, is time that
# only one of the servers spends there: the query runs other code, though both executables have it. These
# samples count as samples outside of functions with identical code.
ONE_SIDED_RATIO = 5
ONE_SIDED_SIGMAS = 3
# With fewer samples on a server, or fewer counter runs, there is no verdict.
MIN_SAMPLES = 1000
MIN_COUNTER_RUNS = 3
# A function that is only a caller is compared, for the details, when this share of the samples is under it.
CALLER_SHARE_TO_COMPARE = 0.02

RUNS_HEADER = ["stack_placement", "test", "query_index", "side", "kind", "run_id", "statements", "duration_ms", "cpu_us"] + COUNTERS + ["running_fraction"]
SAMPLES_HEADER = ["stack_placement", "test", "query_index", "side", "count", "frames"]


def run(command, stdin=None):
    result = subprocess.run(command, input=stdin, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(f"{command[0]} exited with {result.returncode}: {result.stderr[-2000:]}")
    return result.stdout


# --- collect ---------------------------------------------------------------------------------------------------------


def collect(args):
    # (server index) -> {run id: (test, query index, kind)}
    wanted = [{}, {}]
    for raw_file in sorted(glob.glob(os.path.join(args.confirm_dir, f"*-raw-{args.stack_placement}.tsv"))):
        test = os.path.basename(raw_file)[: -len(f"-raw-{args.stack_placement}.tsv")]
        with open(raw_file, encoding="utf-8") as raw:
            for line in raw:
                fields = line.rstrip("\n").split("\t")
                if fields[0] != "code-placement":
                    continue
                _, query_index, run_id, server = fields[:4]
                match = RUN_ID.match(run_id)
                if not match or match[1] != test or match[2] != query_index or server not in ("0", "1") or (match[3] != "cpu" and match[3] not in COUNTERS):
                    raise RuntimeError(f"Unexpected row in {raw_file}: {line!r}")
                wanted[int(server)][run_id] = (test, int(query_index), match[3])
    if not wanted[0] and not wanted[1]:
        print(f"code_placement: no code placement runs at stack placement {args.stack_placement}")
        return

    runs, samples = [], []
    events = ", ".join(f"sum(ProfileEvents['{counter}'])" for counter in COUNTERS)
    for side, port, ids in zip(SIDES, args.port, wanted):
        client = [args.client, "--port", str(port)]
        run(client + ["--query", "SYSTEM FLUSH LOGS"])
        # The ids hold only the characters of `RUN_ID`, so they need no escaping.
        id_list = ", ".join(f"'{run_id}'" for run_id in sorted(ids))
        rows = run(
            client
            + [
                "--format",
                "TSV",
                "--query",
                f"""SELECT query_id, count(), sum(query_duration_ms), sum(ProfileEvents['OSCPUVirtualTimeMicroseconds']),
                    {events},
                    min(if(ProfileEvents['PerfMinEnabledTime'] > 0,
                        ProfileEvents['PerfMinEnabledRunningTime'] / ProfileEvents['PerfMinEnabledTime'], 1))
                FROM system.query_log
                WHERE type = 'QueryFinish' AND event_date >= yesterday() AND query_id IN ({id_list})
                GROUP BY query_id ORDER BY query_id""",
            ]
        )
        seen = set()
        for row in rows.splitlines():
            fields = row.split("\t")
            test, query_index, kind = ids[fields[0]]
            seen.add(fields[0])
            # (The runs with the CPU profiler too: how many times the query ran in them is needed to compare
            # the numbers of samples.)
            runs.append([args.stack_placement, test, query_index, side, kind] + fields)
        missing = sorted(set(ids) - seen)
        if missing:
            raise RuntimeError(f"No rows in system.query_log of the {side} server for {missing[:3]} ({len(missing)} runs)")
        # One row per distinct stack. `system.trace_log` stores the addresses of the executable as offsets in
        # its image, so they do not depend on where it was loaded.
        cpu_ids = ", ".join(f"'{run_id}'" for run_id in sorted(ids) if ids[run_id][2] == "cpu")
        traces = run(
            client
            + [
                "--format",
                "JSONCompactEachRow",
                "--query",
                f"""SELECT query_id, trace, count() FROM system.trace_log
                WHERE trace_type = 'CPU' AND event_date >= yesterday() AND query_id IN ({cpu_ids})
                GROUP BY query_id, trace""",
            ]
        )
        stacks = {}
        for line in traces.splitlines():
            run_id, frames, count = json.loads(line)
            test, query_index, _ = ids[run_id]
            key = (test, query_index, ",".join(format(int(frame), "x") for frame in frames))
            stacks[key] = stacks.get(key, 0) + int(count)
        for (test, query_index, frames), count in sorted(stacks.items()):
            samples.append([args.stack_placement, test, query_index, side, count, frames])

    for name, header, rows in (("runs", RUNS_HEADER, runs), ("samples", SAMPLES_HEADER, samples)):
        path = os.path.join(args.confirm_dir, f"code-placement-{name}.tsv")
        new = not os.path.exists(path)
        with open(path, "a", encoding="utf-8") as out:
            if new:
                out.write("\t".join(header) + "\n")
            for row in rows:
                out.write("\t".join(str(value) for value in row) + "\n")
    print(f"code_placement: stack placement {args.stack_placement}: {len(runs)} runs, {len(samples)} distinct stacks")


# --- verdict ---------------------------------------------------------------------------------------------------------


def read_table(path):
    with open(path, encoding="utf-8") as source:
        header = source.readline().rstrip("\n").split("\t")
        return [dict(zip(header, line.rstrip("\n").split("\t"))) for line in source]


def reproduced_slowdowns(confirm_dir):
    """{(test, query index): (client time of the left server, of the right server)}, in seconds, of the
    queries that `confirm_changes` flagged, reran, and did not list as unconfirmed, and that got slower."""
    flagged, unconfirmed, result = set(), set(), {}
    with open(os.path.join(confirm_dir, "flagged-queries.tsv"), encoding="utf-8") as source:
        for fields in csv.reader(source, delimiter="\t"):
            flagged.add((fields[0], int(fields[1])))
    with open(os.path.join(confirm_dir, "unconfirmed-queries.tsv"), encoding="utf-8") as source:
        for fields in csv.reader(source, delimiter="\t"):
            unconfirmed.add((fields[0], int(fields[1])))
    with open(os.path.join(confirm_dir, "query-metric-stats.tsv"), encoding="utf-8") as source:
        for fields in csv.reader(source, delimiter="\t"):
            key = (fields[4], int(fields[5]))
            left, right = json.loads(fields[0])[0], json.loads(fields[1])[0]
            if key in flagged and key not in unconfirmed and right > left > 0:
                result[key] = (left, right)
    return result


class Executables:
    """The two executables, and the comparison of their functions, remembered between the queries."""

    def __init__(self, left, right):
        self.elf = {"left": elf_code_compare.Elf(left), "right": elf_code_compare.Elf(right)}
        self.functions = {"left": {}, "right": {}}  # address -> (start, size, names) or None
        self.pair = {"left": {}, "right": {}}  # start of a function -> key of `self.pairs`
        self.shared_names = {"left": {}, "right": {}}  # start of a function -> see `shared`
        self.pairs = {}  # (start in left or None, start in right or None) -> {"status", "notes"}

    def function_at(self, side, address):
        cache = self.functions[side]
        if address not in cache:
            cache[address] = self.elf[side].function_at(address)
        return cache[address]

    def shared(self, side, function):
        """Whether the name of the function, given as (start, size, names), does not tell which function of the
        other executable it is: several functions have it (see `elf_code_compare.shared_name`)."""
        cache = self.shared_names[side]
        if function[0] not in cache:
            other = "right" if side == "left" else "left"
            cache[function[0]] = elf_code_compare.shared_name(self.elf[side], function, self.elf[other])
        return cache[function[0]]

    def pair_of(self, side, function, above=()):
        """The key in `self.pairs` of the pair that the function, given as (start, size, names), is in.

        `above` are the return addresses over the function in the stack of a sample, the nearest first. They
        are for a function whose name several functions have (see `shared`): what tells its counterpart is the
        call that led to it. If the caller has identical code in both executables, what it calls at the same
        place is the same function in both, whatever the names are. Without such a call (the stack ends, the
        function was called through a pointer or jumped to, the caller differs) the function is `ambiguous`,
        which is not identical, whatever the code of the functions of that name is. Every stack tells it for
        itself: the linker folds functions with identical code, so one function of this executable can be
        two of the other one, each with its own callers."""
        start = function[0]
        other = "right" if side == "left" else "left"
        elf, other_elf = self.elf[side], self.elf[other]

        def keyed(other_start):
            return (start, other_start) if side == "left" else (other_start, start)

        if self.shared(side, function):
            caller = self.function_at(side, above[0] - 1) if above else None
            if caller is not None and elf_code_compare.call_target(elf, above[0]) == start:
                caller_key = self.pair_of(side, caller, above[1:])
                if self.pairs[caller_key]["status"] == "identical":
                    other_caller = caller_key[1] if side == "left" else caller_key[0]
                    target = elf_code_compare.call_target(other_elf, other_caller + above[0] - caller[0])
                    counterpart = other_elf.function_at(target) if target is not None else None
                    if counterpart is not None and counterpart[0] == target:
                        key = keyed(target)
                        if key not in self.pairs:
                            identical, _, notes = elf_code_compare.compare_function(elf, function[:2], other_elf, counterpart[:2])
                            self.pairs[key] = {"status": "identical" if identical else "changed", "notes": notes}
                        return key
            key = keyed(None)
            self.pairs[key] = {
                "status": "ambiguous",
                "notes": ["several functions have this name, and no direct call from identical code tells which one it is"],
            }
            return key
        if start not in self.pair[side]:
            match = elf_code_compare.match_function(elf, function, other_elf)
            if match is None:
                key = keyed(None)
                self.pairs[key] = {"status": "absent", "notes": [f"no function of this name in the {other} executable"]}
            else:
                (other_start, _), identical, _, notes = match
                key = keyed(other_start)
                # The status is of the code of these two functions. The pair is not remembered for the function
                # of the other executable: that one is matched on its own when it has samples, because it can
                # have more names (the linker folds functions), and then it is identical only if it is identical
                # to every function that has one of them.
                self.pairs.setdefault(key, {"status": "identical" if identical else "changed", "notes": notes})
            self.pair[side][start] = key
        return self.pair[side][start]


def judge(executables, left_seconds, right_seconds, runs, samples):
    """`left_seconds`, `right_seconds`: the client time of the query in the rerun; `runs`, `samples`: its rows
    of `code-placement-runs.tsv` and `code-placement-samples.tsv`.
    Returns (verdict, summary, lines of the details)."""
    # 1. The counters.
    counter_rows = [row for row in runs if row.get("kind") in COUNTERS]
    counters = {}
    for counter in COUNTERS:
        medians = []
        for side in SIDES:
            values = [float(row[counter]) for row in counter_rows if row["kind"] == counter and row["side"] == side]
            medians.append(statistics.median(values) if values else 0)
        counters[counter] = (medians[0], medians[1], medians[1] / medians[0] if medians[0] and medians[1] else None)
    counter_runs = [min(sum(1 for row in counter_rows if row["kind"] == counter and row["side"] == side) for counter in COUNTERS) for side in SIDES]
    multiplexed = any(float(row["running_fraction"]) < 0.99 for row in counter_rows)
    instructions, branches, cycles = (counters[c][2] for c in ("PerfInstructions", "PerfBranchInstructions", "PerfCPUCycles"))
    # The extra cycles as seconds of CPU time, by the cycles that a second of CPU time has on the left server.
    left_cpu_seconds = statistics.median([float(row["cpu_us"]) for row in counter_rows if row["kind"] == "PerfCPUCycles" and row["side"] == "left"] or [0]) / 1e6
    extra_cpu_seconds = (cycles - 1) * left_cpu_seconds if cycles else 0
    extra_seconds = right_seconds - left_seconds
    front_end = back_end = None
    extra_cycles = counters["PerfCPUCycles"][1] - counters["PerfCPUCycles"][0]
    if counters["PerfStalledCyclesFrontend"][0] and extra_cycles > 0:
        front_end = (counters["PerfStalledCyclesFrontend"][1] - counters["PerfStalledCyclesFrontend"][0]) / extra_cycles
        back_end = (counters["PerfStalledCyclesBackend"][1] - counters["PerfStalledCyclesBackend"][0]) / extra_cycles

    # 2. The samples by function.
    # How many times the query ran with the CPU profiler on each server (a short query is repeated there, see
    # `perf.py`): the numbers of samples of the two servers are compared for the same number of runs.
    profiled = [sum(int(row["statements"]) for row in runs if row.get("kind") == "cpu" and row["side"] == side) for side in SIDES]
    weight = [min(profiled) / count if count else 1 for count in profiled]

    def more(left, right):
        """The extra samples of the right server."""
        return max(0, right * weight[1] - left * weight[0])

    total = {side: 0 for side in SIDES}
    outside = {side: 0 for side in SIDES}
    # (start of a function, the return addresses over it if they are needed to pair it, see `pair_of`) ->
    # [samples in it, samples under it, function]
    counts = {side: {} for side in SIDES}
    for row in samples:
        side = row["side"]
        count = int(row["count"])
        frames = [int(frame, 16) for frame in row["frames"].split(",") if frame]
        total[side] += count
        seen = set()
        for depth, address in enumerate(frames):
            # The address of the interrupted instruction is stored one byte further, and a return address
            # points after the call, which can be the start of the next function.
            function = executables.function_at(side, address - 1)
            if function is None:
                if depth == 0:
                    outside[side] += count
                continue
            above = tuple(frames[depth + 1 :]) if executables.shared(side, function) else ()
            entry = counts[side].setdefault((function[0], above), [0, 0, function])
            if depth == 0:
                entry[0] += count
            elif function[0] not in seen:
                entry[1] += count
            seen.add(function[0])
    records = {}  # key of a pair -> {"self": [left, right], "under": [left, right], "function": (start, size, names)}
    for index, side in enumerate(SIDES):
        for (_, above), (own, under, function) in counts[side].items():
            if not own and under < CALLER_SHARE_TO_COMPARE * total[side]:
                continue
            record = records.setdefault(executables.pair_of(side, function, above), {"self": [0, 0], "under": [0, 0], "function": function})
            record["self"][index] += own
            record["under"][index] += under
    # The extra samples: what the right server has more than the left one in all. (Not the sum of what every
    # function has more: the noise of counting alone moves samples between the functions, and that sum grows
    # with it.)
    extra = more(total["left"], total["right"])
    # The samples that are not in a function of the executable (a shared library, generated code) are one
    # more place where the right server can have extra samples, and never one with identical code.
    outside_extra = more(outside["left"], outside["right"])
    # status -> [functions, left samples, right samples, the difference of them, the extra samples of the functions]
    by_status = {}
    for key, record in records.items():
        if record["self"][0] or record["self"][1]:
            status = by_status.setdefault(executables.pairs[key]["status"], [0, 0, 0, 0, 0])
            status[0] += 1
            status[1] += record["self"][0]
            status[2] += record["self"][1]
            status[3] += record["self"][1] * weight[1] - record["self"][0] * weight[0]
            status[4] += more(*record["self"])
    # The time that only one of the servers spends in a function with identical code (see `ONE_SIDED_RATIO`).
    # The pairs that share a function are counted together: the linker folds functions with identical code,
    # so one function of an executable can be in several pairs.
    parent = {}

    def group(node):
        while parent.setdefault(node, node) != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    identical_pairs = [(key, record["self"]) for key, record in records.items() if executables.pairs[key]["status"] == "identical"]
    for key, _ in identical_pairs:
        parent[group(("left", key[0]))] = group(("right", key[1]))
    groups = {}
    for key, (left, right) in identical_pairs:
        both = groups.setdefault(group(("left", key[0])), [0, 0])
        both[0] += left * weight[0]
        both[1] += right * weight[1]
    one_sided = [0, 0]  # in samples of each server
    if all(profiled):
        for left, right in groups.values():
            noise = ONE_SIDED_SIGMAS * math.sqrt(left * weight[0] + right * weight[1])
            one_sided[0] += max(0, left - ONE_SIDED_RATIO * right - noise) / weight[0]
            one_sided[1] += max(0, right - ONE_SIDED_RATIO * left - noise) / weight[1]
    other_left = outside["left"] + one_sided[0] + sum(s[1] for name, s in by_status.items() if name != "identical")
    other_right = outside["right"] + one_sided[1] + sum(s[2] for name, s in by_status.items() if name != "identical")
    other_extra = outside_extra + one_sided[1] * weight[1] + sum(s[4] for name, s in by_status.items() if name != "identical")

    # 3. The verdict. `no` holds what speaks against the placement, `unknown` what is missing to tell.
    no, unknown = [], []
    if min(counter_runs) < MIN_COUNTER_RUNS:
        unknown.append(f"too few runs with counters ({counter_runs[0]} / {counter_runs[1]})")
    elif not instructions or not branches or not cycles:
        unknown.append("no hardware counters")
    elif multiplexed:
        unknown.append("the counters were not counted all the time")
    else:
        if abs(instructions - 1) > SAME_WORK_TOLERANCE or abs(branches - 1) > SAME_WORK_TOLERANCE:
            no.append(f"not the same work: instructions x{instructions:.4f}, branches x{branches:.4f}")
        if extra_cpu_seconds < CYCLES_SHARE_OF_SLOWDOWN * extra_seconds:
            no.append(
                f"the slowdown is not CPU cycles: {extra_seconds * 1000:+.1f} ms of client time,"
                f" {extra_cpu_seconds * 1000:+.1f} ms of CPU time by the cycles (x{cycles:.3f})"
            )
        elif front_end is not None and front_end < FRONT_END_SHARE_OF_EXTRA_CYCLES:
            no.append(f"the extra cycles are not stalls of the front end ({front_end:.0%} front end, {back_end:.0%} back end)")
    if min(total.values()) < MIN_SAMPLES:
        unknown.append(f"too few CPU samples ({total['left']} / {total['right']})")
    else:
        shares = f"{other_left / total['left']:.1%} / {other_right / total['right']:.1%} of the CPU samples"
        where = "are not in functions with identical machine code that take the time on both servers"
        if other_left > CHANGED_SHARE_LIMIT * total["left"] or other_right > CHANGED_SHARE_LIMIT * total["right"]:
            no.append(f"the code differs where the time is: {shares} {where}")
        elif not all(profiled):
            unknown.append("the number of runs with the CPU profiler is not known, so the extra samples are not either")
        elif not extra:
            unknown.append(
                f"the CPU samples do not show the slowdown: {total['left']} / {total['right']} of them"
                f" in {profiled[0]} / {profiled[1]} runs of the query"
            )
        elif other_extra > CHANGED_EXTRA_LIMIT * extra:
            no.append(f"the code differs where the time is: {shares} and {other_extra / extra:.0%} of the extra samples {where}")
    verdict = "not placement" if no else "undetermined" if unknown else "placement"
    if verdict == "placement":
        identical = by_status.get("identical", [0, 0, 0])
        summary = (
            f"the same work (instructions x{instructions:.4f}, branches x{branches:.4f}) takes more cycles"
            f" (x{cycles:.3f}, {extra_cpu_seconds * 1000:+.1f} ms of CPU time for {extra_seconds * 1000:+.1f} ms of client time)"
            + (f", {front_end:.0%} of the extra cycles are stalls of the front end" if front_end is not None else "")
            + f"; {identical[1] / total['left']:.1%} / {identical[2] / total['right']:.1%} of the CPU samples are in"
            f" {identical[0]} functions with identical machine code at other addresses"
        )
    else:
        summary = "; ".join(no + unknown)

    # 4. The details.
    lines = [
        f"verdict: {verdict}",
        f"summary: {summary}",
        "",
        f"client time in the rerun: {left_seconds * 1000:.1f} ms -> {right_seconds * 1000:.1f} ms (x{right_seconds / left_seconds:.3f});"
        f" CPU time of a run with counters on the left server: {left_cpu_seconds * 1000:.1f} ms",
    ]
    lines.append(f"{'counter (median of ' + str(counter_runs[0]) + ' / ' + str(counter_runs[1]) + ' runs)':40} {'left':>16} {'right':>16} {'ratio':>8}")
    for counter, (left, right, ratio) in counters.items():
        if ratio:
            lines.append(f"{counter:40} {left:16,.0f} {right:16,.0f} {ratio:8.4f}")
    if front_end is not None:
        lines.append(f"of the extra cycles: {front_end:.0%} are stalls of the front end, {back_end:.0%} of the back end")
    lines.append("")
    lines.append(
        f"CPU samples: {total['left']} / {total['right']} in {profiled[0]} / {profiled[1]} runs of the query,"
        f" not in a function of the executable: {outside['left']} / {outside['right']}"
    )
    if all(profiled):
        lines.append(
            f"extra samples of the right server, for the same number of runs of the query: {extra:.0f};"
            f" of them outside of functions with identical code that take the time on both servers: {other_extra:.0f}"
        )
        lines.append(
            f"samples of functions with identical code beyond {ONE_SIDED_RATIO} times those of the other server"
            f" (and the noise of counting): {one_sided[0]:.0f} / {one_sided[1]:.0f}"
        )
    lines.append(f"{'functions with samples':24} {'count':>6} {'left':>8} {'right':>8} {'extra':>8}")
    for status, (count, left, right, difference, _) in sorted(by_status.items()):
        lines.append(
            f"{status:24} {count:6} {left / max(total['left'], 1):8.2%} {right / max(total['right'], 1):8.2%}"
            f" {difference / extra if extra else 0:+8.1%}"
        )
    lines.append("")
    top = sorted(records.items(), key=lambda item: -max(item[1]["self"]))[:25]
    callers = sorted(
        (item for item in records.items() if executables.pairs[item[0]]["status"] != "identical" and any(item[1]["under"])),
        key=lambda item: -max(item[1]["under"]),
    )[:10]
    lines.append(f"{'left':>8} {'right':>8} {'delta':>7}  {'code':9} {'moved by':>10}  function")
    for key, record in top:
        pair = executables.pairs[key]
        moved = f"{key[1] - key[0]:+#x}" if None not in key else ""
        note = f"  [{'; '.join(pair['notes'][:2])}]" if pair["status"] != "identical" and pair["notes"] else ""
        # (The delta is for the same number of runs of the query on both servers.)
        delta = record["self"][1] * weight[1] - record["self"][0] * weight[0]
        lines.append(
            f"{record['self'][0]:8} {record['self'][1]:8} {delta:+7.0f}  {pair['status']:9} {moved:>10}"
            f"  \0{record['function'][2][0]}\0{note}"
        )
    if callers:
        lines.append("")
        lines.append("functions that are not identical, by the samples under them (as callers):")
        for key, record in callers:
            pair = executables.pairs[key]
            lines.append(
                f"{record['under'][0]:8} {record['under'][1]:8}          {pair['status']:9}"
                f"  \0{record['function'][2][0]}\0  [{'; '.join(pair['notes'][:2])}]"
            )
    return verdict, summary, lines


def demangle(clickhouse_local, lines):
    """Replace the mangled names, which `judge` put between zero bytes, with readable ones."""
    names = sorted({part for line in lines for part in line.split("\0")[1::2]})
    readable = {}
    if names:
        # Without `--tmp`, a build that has the option keeps its data in a directory of the home, and a locked or
        # broken directory there fails the query. A build without the option rejects it, and uses a temporary
        # directory anyway (see `local_command` in ci/jobs/performance_tests.py).
        options = subprocess.run([clickhouse_local, "--help"], stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False).stdout
        tmp = ["--tmp"] if re.search(r"^\s*--tmp\s", options, re.MULTILINE) else []
        output = run(
            [clickhouse_local]
            + tmp
            + ["--input-format", "LineAsString", "--structure", "name String", "--output-format", "TSVRaw", "--query", "SELECT demangle(name) FROM table"],
            stdin="".join(name + "\n" for name in names),
        ).splitlines()
        if len(output) != len(names):
            raise RuntimeError(f"Got {len(output)} names for {len(names)}")
        readable = dict(zip(names, output))
    result = []
    for line in lines:
        parts = line.split("\0")
        parts[1::2] = [readable[name][:150] for name in parts[1::2]]
        result.append("".join(parts))
    return result


def verdict(args):
    slowdowns = reproduced_slowdowns(args.confirm_dir)
    if not slowdowns:
        print("code_placement: no reproduced slowdowns")
        return
    runs_path = os.path.join(args.confirm_dir, "code-placement-runs.tsv")
    samples_path = os.path.join(args.confirm_dir, "code-placement-samples.tsv")
    if not os.path.exists(runs_path) or not os.path.exists(samples_path):
        print("code_placement: no code placement runs were collected")
        return
    runs, samples = read_table(runs_path), read_table(samples_path)
    executables = Executables(*args.binary)
    details = []
    # The verdicts first, each written as soon as it is known: the details are not worth losing a verdict for.
    with open(os.path.join(args.confirm_dir, "code-placement.tsv"), "w", encoding="utf-8") as table:
        for (test, query_index), (left_seconds, right_seconds) in sorted(slowdowns.items()):
            query_runs = [row for row in runs if row["test"] == test and int(row["query_index"]) == query_index]
            query_samples = [row for row in samples if row["test"] == test and int(row["query_index"]) == query_index]
            if not query_runs and not query_samples:
                continue
            result, summary, lines = judge(executables, left_seconds, right_seconds, query_runs, query_samples)
            table.write(f"{test}\t{query_index}\t{result}\t{summary}\n")
            table.flush()
            details += [f"=== {test} #{query_index} ==="] + lines + [""]
            print(f"code_placement: {test} #{query_index}: {result}: {summary}")
    with open(os.path.join(args.confirm_dir, "code-placement-details.txt"), "w", encoding="utf-8") as out:
        out.write("\n".join(demangle(args.clickhouse_local, details)) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    collect_parser = commands.add_parser("collect")
    collect_parser.add_argument("--confirm-dir", required=True)
    collect_parser.add_argument("--stack-placement", type=int, required=True)
    collect_parser.add_argument("--port", type=int, nargs=2, required=True)
    collect_parser.add_argument("--client", default="clickhouse-client")
    collect_parser.set_defaults(function=collect)
    verdict_parser = commands.add_parser("verdict")
    verdict_parser.add_argument("--confirm-dir", required=True)
    verdict_parser.add_argument("--binary", nargs=2, required=True)
    verdict_parser.add_argument("--clickhouse-local", default="clickhouse-local")
    verdict_parser.set_defaults(function=verdict)
    args = parser.parse_args()
    args.function(args)


if __name__ == "__main__":
    main()
