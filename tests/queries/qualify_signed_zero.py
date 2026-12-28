#!/usr/bin/env python3
"""Check signed-zero set operators in an exact local ClickHouse build.

Pass --binary, --revision (the full Git SHA), --sha256 (executable digest)
and a new --output directory. Add --optimizer to check mixed-sign keys,
whole group counts and ordered LIMIT BY results under filter pushdown.
Exit 0 allows changes of an unordered representative, 1 indicates a
confirmed mismatch and 2 an incomplete run. Requires Python 3.11 or newer.
"""

import argparse
import csv
import hashlib
import itertools
import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

REWRITE = "rewrite_intersect_except_distinct_to_join"
PUSHDOWN = "query_plan_filter_push_down"
TYPES = {
    "Float32": ("toFloat32('{}')", "x"),
    "Float64": ("toFloat64('{}')", "x"),
    "Nullable(Float64)": ("toNullable(toFloat64('{}'))", "x"),
    "Tuple(Float64, UInt8)": ("tuple(toFloat64('{}'), toUInt8(1))", "x.1"),
    "Array(Float64)": ("[toFloat64('{}')]", "x[1]"),
}
OPERATIONS = ("INTERSECT ALL", "EXCEPT ALL", "INTERSECT DISTINCT", "EXCEPT DISTINCT")
SINGLETONS = (("-", "+"), ("+", "-"), ("-", "-"), ("+", "+"))
REPEATED = (("---", "++"), ("++", "---"), ("+++", "--"), ("--", "+++"))
NULLS = (("N", "N"), ("N", "-"), ("+", "N"), ("--NN", "+N"), ("+N", "--NN"))


def execute(binary, output, batch):
    with tempfile.TemporaryDirectory(dir=output) as temp:
        result = subprocess.run(
            [binary, "local", "--path", f"{temp}/data", "--multiquery"],
            input=";\n".join(batch) + ";\n",
            text=True,
            capture_output=True,
            cwd=temp,
            timeout=100,
            check=False,
        )
        if result.returncode:
            raise RuntimeError(
                f"clickhouse local exited {result.returncode}: {result.stderr[:1000]}"
            )
        return [row.split("\t") for row in result.stdout.splitlines()]


def operand(kind, tokens):
    def expression(token):
        if token == "N":
            return "CAST(NULL AS Nullable(Float64))"
        return TYPES[kind][0].format({"-": "-0", "+": "0", "1": "1"}[token])

    values = ", ".join(map(expression, tokens))
    return values if len(tokens) == 1 else f"arrayJoin([{values}])"


def source(kind, left, op, right):
    return (
        f"(SELECT {operand(kind, left)} AS x {op} SELECT {operand(kind, right)} AS x)"
    )


def counts(kind):
    x = TYPES[kind][1]
    sign = f"bitTest(reinterpretAsUInt64(toFloat64({x})), 63)"
    return (
        f"count(), countIf({x} = 0 AND {sign}), "
        f"countIf({x} = 0 AND NOT {sign}), countIf(isNull({x}))"
    )


def expected(left, op, right, keep):
    # The left input has at most one sign per equality class.
    def bag(values):
        return Counter(values.replace("-", "+"))

    lhs, rhs = bag(left), bag(right)
    if op.endswith("DISTINCT"):
        lhs, rhs = Counter(lhs.keys()), Counter(rhs.keys())
    remaining = lhs & rhs if op.startswith("INTERSECT") else lhs - rhs
    negative = remaining["+"] if "-" in left and keep != "+" else 0
    positive = remaining["+"] if "+" in left and keep != "-" else 0
    nulls = remaining["N"] if not keep else 0
    return negative + positive + nulls, negative, positive, nulls


def cases(kind):
    for left, right in SINGLETONS:
        yield "singleton", left, right, "", None
    for left, right in REPEATED:
        yield "repeated", left, right, "", None
    for sign in "-+":
        yield "unequal", sign, "1", "", None
    if kind == "Nullable(Float64)":
        for left, right in NULLS:
            yield "null", left, right, "", None
    for left, right in SINGLETONS[:2]:
        for keep, pushdown in itertools.product("-+", (None, 0, 1)):
            yield "filter", left, right, keep, pushdown


def condition(kind, keep, pushdown):
    sql = ""
    if keep:
        op = "<" if keep == "-" else ">"
        sql += f" WHERE 1 / {TYPES[kind][1]} {op} 0"
    if pushdown is not None:
        sql += f" SETTINGS {PUSHDOWN} = {pushdown}"
    return sql


def check_profile(binary, output, mode, switch, default_pushdown, records, plans):
    batch = []
    if mode != "default":
        batch.append(f"SET {REWRITE} = {switch}")
    value = (
        f"toUInt8(getSetting('{REWRITE}'))" if switch is not None else "'unsupported'"
    )
    batch.append(f"SELECT {value}, toUInt8(getSetting('{PUSHDOWN}'))")
    checks = []
    for kind in TYPES:
        for sign in "-+":
            batch.append(
                f"SELECT toTypeName(x), {counts(kind)} FROM (SELECT {operand(kind, sign)} AS x) GROUP BY toTypeName(x)"
            )
        batch.append(f"SELECT {operand(kind, '-')} = {operand(kind, '+')}")
        for op in OPERATIONS:
            example = source(kind, "-", op, "+")
            batch.append(
                "SELECT countIf(position(explain, 'IntersectOrExcept') > 0), "
                f"countIf(position(explain, 'Join (') > 0) FROM (EXPLAIN PLAN {example[1:-1]})"
            )
            for family, left, right, keep, pushdown in cases(kind):
                expr = source(kind, left, op, right)
                query = (
                    f"SELECT {len(checks)}, toUInt8(getSetting('{PUSHDOWN}')), {counts(kind)} "
                    f"FROM {expr}{condition(kind, keep, pushdown)}"
                )
                batch.append(query)
                checks.append((kind, op, family, left, right, keep, pushdown))
    rows = iter(execute(binary, output, batch))
    actual_switch, actual_pushdown = next(rows)
    if (
        actual_switch != ("unsupported" if switch is None else str(switch))
        or int(actual_pushdown) != default_pushdown
    ):
        raise RuntimeError(
            f"Unexpected profile {mode}: {actual_switch}, {actual_pushdown}"
        )
    index = 0
    for kind in TYPES:
        for sign in "-+":
            typed, *actual = next(rows)
            if typed != kind or tuple(map(int, actual)) != expected(
                sign, "INTERSECT ALL", sign, ""
            ):
                raise RuntimeError(f"Invalid {kind} input for {sign}: {typed} {actual}")
        if next(rows) != ["1"]:
            raise RuntimeError(f"Invalid zero equality for {kind}")
        for op in OPERATIONS:
            native, join = map(int, next(rows))
            if bool(native) == bool(join):
                raise RuntimeError(
                    f"Unknown plan for {mode} {kind} {op}: {native} {join}"
                )
            if bool(join) != (switch == 1 and op.endswith("DISTINCT")):
                raise RuntimeError(
                    f"Unexercised plan for {mode} {kind} {op}: {native} {join}"
                )
            plans.writerow(
                (
                    mode,
                    actual_switch,
                    kind,
                    op,
                    "IntersectOrExcept" if native else "Join",
                )
            )
            while index < len(checks) and checks[index][:2] == (kind, op):
                _, _, family, left, right, keep, pushdown = checks[index]
                row_id, observed_pushdown, *values = map(int, next(rows))
                if row_id != index or len(values) != 4:
                    raise RuntimeError(f"Malformed result for {checks[index]}")
                if observed_pushdown != (
                    default_pushdown if pushdown is None else pushdown
                ):
                    raise RuntimeError(
                        f"Unexpected filter pushdown setting for {checks[index]}"
                    )
                target = expected(left, op, right, keep)
                passed = tuple(values) == target
                records.writerow(
                    (
                        mode,
                        actual_switch,
                        family,
                        kind,
                        op,
                        left,
                        right,
                        keep,
                        "default" if pushdown is None else pushdown,
                        observed_pushdown,
                        *target,
                        *values,
                        "pass" if passed else "fail",
                    )
                )
                index += 1
    if index != len(checks) or next(rows, None) is not None:
        raise RuntimeError(f"Unexpected number of results in {mode}")


def mixed_sign_filters(binary, output, mode, switch, writer):
    # A mixed-sign left input has no predetermined representative. Observe it
    # without pushdown before applying the same filter to the output.
    kind = "Float64"
    batch = [] if mode == "default" else [f"SET {REWRITE} = {switch}"]
    for op in OPERATIONS[2:]:
        expr = source(kind, "+-", op, "+" if op.startswith("INTERSECT") else "1")
        for keep, pushdown in (("", 0), ("-", 0), ("-", 1)):
            batch.append(
                f"SELECT {counts(kind)} FROM {expr}{condition(kind, keep, pushdown)}"
            )
    rows = execute(binary, output, batch)
    if len(rows) != 6 or any(len(row) != 4 for row in rows):
        raise RuntimeError("Malformed mixed-sign result")
    for op, start in zip(OPERATIONS[2:], (0, 3)):
        before, disabled, enabled = [
            tuple(map(int, row)) for row in rows[start : start + 3]
        ]
        # For DISTINCT the optimizer's weight is the result count.
        status = optimizer_status(
            op,
            "+-",
            "-",
            (*before, before[0]),
            (*disabled, disabled[0]),
            (*enabled, enabled[0]),
        )
        writer.writerow((mode, op, *before, *disabled, *enabled, status))


def optimizer_cases(kind, left, profiles):
    values = operand(kind, left)
    data = f"(SELECT {values} AS x)"
    yield "GROUP BY", "default", f"(SELECT x, count() AS n FROM {data} GROUP BY x)"
    first, second = (operand(kind, sign) for sign in left)
    ordered = f"(SELECT arrayJoin([(1, {first}), (2, {second})]) AS r)"
    yield "LIMIT BY", "default", (
        f"(SELECT r.1 AS n, r.2 AS x FROM {ordered} ORDER BY n LIMIT 1 BY x)"
    )
    if left[0] == left[1]:
        return
    yield "DISTINCT", "default", f"(SELECT DISTINCT x FROM {data})"
    for profile in profiles:
        for op in OPERATIONS[2:]:
            right = "+" if op == "INTERSECT DISTINCT" else "1"
            yield op, profile, source(kind, left, op, right)


def optimizer_status(op, left, keep, before, control, result):
    # A mixed group need not choose a particular zero. Its cardinality is
    # fixed, and an ordered LIMIT BY must always retain the first row.
    weight = 2 if op == "GROUP BY" else 1
    negative, positive = (1, 1, 0, 0, weight), (1, 0, 1, 0, weight)
    empty = (0, 0, 0, 0, 0)
    first = negative if left[0] == "-" else positive
    if before not in (negative, positive):
        return "invalid_representative"
    if op == "LIMIT BY" and before != first:
        return "invalid_control"
    retained = negative if keep == "-" else positive
    if control != (before if before == retained else empty):
        return "invalid_control"
    if result == control:
        return "pass"
    if result not in (empty, retained) or op == "LIMIT BY":
        return "fail"
    return "plan_difference"


def optimizer_checks(binary, output, profiles, default_pushdown):
    batch = []
    cases_to_check = {}
    switches = {"off": 0, "default": default_pushdown, "on": 1}
    observations = [("", "off"), *itertools.product("-+", switches)]
    for kind, left in itertools.product(TYPES, ("+-", "-+", "++", "--")):
        for op, mode, expr in optimizer_cases(kind, left, profiles):
            witness = "sum(n)" if op in ("GROUP BY", "LIMIT BY") else "count()"
            rewrite = (
                f"toUInt8(getSetting('{REWRITE}'))"
                if profiles[mode] is not None
                else "'unsupported'"
            )
            key = op, mode, kind, left
            cases_to_check[key] = {}
            for keep, setting in observations:
                pushdown = None if setting == "default" else switches[setting]
                suffix = condition(kind, keep, pushdown)
                if mode != "default":
                    suffix += ", " if pushdown is not None else " SETTINGS "
                    suffix += f"{REWRITE} = {profiles[mode]}"
                cases_to_check[key][keep, setting] = len(batch)
                batch.append(
                    f"SELECT {len(batch)}, {rewrite}, toUInt8(getSetting('{PUSHDOWN}')), "
                    f"{counts(kind)}, {witness} FROM {expr}{suffix}"
                )

    rows = execute(binary, output, batch)
    if len(rows) != len(batch):
        raise RuntimeError("Missing optimizer observations")
    with (output / "optimizer.tsv").open("w") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(
            "operator profile type lhs keep pushdown rewrite effective_pushdown".split()
            + [
                f"{state}_{column}"
                for state in ("before", "off", "actual")
                for column in ("count", "negative", "positive", "nulls", "weight")
            ]
            + ["status"]
        )
        for (op, mode, kind, left), indexes in cases_to_check.items():
            switch = "unsupported" if profiles[mode] is None else str(profiles[mode])
            values = {}
            for (keep, setting), index in indexes.items():
                expected_fields = [str(index), switch, str(switches[setting])]
                if rows[index][:3] != expected_fields or len(rows[index]) != 8:
                    raise RuntimeError(
                        f"Unexpected optimizer result for {batch[index]}"
                    )
                values[keep, setting] = tuple(map(int, rows[index][3:]))
            before = values["", "off"]
            for keep, setting in itertools.product("-+", ("default", "on")):
                control = values[keep, "off"]
                actual = values[keep, setting]
                status = optimizer_status(op, left, keep, before, control, actual)
                writer.writerow(
                    (
                        op,
                        mode,
                        kind,
                        left,
                        keep,
                        setting,
                        switch,
                        switches[setting],
                        *before,
                        *control,
                        *actual,
                        status,
                    )
                )
    return report(output / "optimizer.tsv")


def report(path):
    with path.open() as stream:
        return dict(
            Counter(row["status"] for row in csv.DictReader(stream, delimiter="\t"))
        )


def qualification_exit(checks, mixed, optimizer=None):
    diagnostics = (mixed,) if optimizer is None else (mixed, optimizer)
    # A confirmed mismatch still fails if a different control was inconclusive.
    if "fail" in checks or any("fail" in counts for counts in diagnostics):
        return 1
    if set(checks) != {"pass"} or any(
        not counts or set(counts) - {"pass", "plan_difference"}
        for counts in diagnostics
    ):
        return 2
    return 0


def run(args):
    binary = args.binary.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True)
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != args.sha256:
        raise RuntimeError(f"Unexpected executable SHA-256 {digest}")
    identity = execute(
        binary,
        output,
        [
            "SELECT version(), revision(), (SELECT value FROM system.build_options WHERE name = 'VERSION_GITHASH'), "
            f"(SELECT groupArray(value) FROM system.settings WHERE name = '{REWRITE}'), toUInt8(getSetting('{PUSHDOWN}'))"
        ],
    )
    [(version, revision, git_hash, settings, pushdown)] = identity
    if git_hash != args.revision:
        raise RuntimeError(f"Unexpected Git revision {git_hash}")
    default = {"[]": None, "['0']": 0, "['1']": 1}[settings]
    profiles = {"default": default}
    if default is not None:
        profiles.update(off=0, on=1)

    with (output / "results.tsv").open("w") as results, (output / "plans.tsv").open(
        "w"
    ) as plans, (output / "mixed.tsv").open("w") as mixed:
        result_writer, plan_writer, mixed_writer = (
            csv.writer(f, delimiter="\t", lineterminator="\n")
            for f in (results, plans, mixed)
        )
        result_writer.writerow(
            "profile rewrite family type operator lhs rhs keep pushdown effective_pushdown "
            "expected negative positive nulls actual actual_negative actual_positive actual_nulls status".split()
        )
        plan_writer.writerow("profile rewrite type operator plan".split())
        mixed_writer.writerow(
            ["profile", "operator"]
            + [
                f"{state}_{column}"
                for state in ("before", "off", "on")
                for column in ("count", "negative", "positive", "nulls")
            ]
            + ["status"]
        )
        for mode, switch in profiles.items():
            check_profile(
                binary, output, mode, switch, int(pushdown), result_writer, plan_writer
            )
            mixed_sign_filters(binary, output, mode, switch, mixed_writer)

    checks = report(output / "results.tsv")
    mixed = report(output / "mixed.tsv")
    summary = {
        "version": version,
        "revision": git_hash,
        "protocol_revision": int(revision),
        "sha256": digest,
        "rewrite_profiles": profiles,
        "unsupported": [] if default is not None else [REWRITE],
        "default_pushdown": int(pushdown),
        "checks": checks,
        "mixed_sign_filters": mixed,
        "expressions": {
            kind: {
                token: operand(kind, token)
                for token in ("-+1N" if kind.startswith("Nullable") else "-+1")
            }
            for kind in TYPES
        },
    }
    if args.optimizer:
        summary["optimizer"] = optimizer_checks(binary, output, profiles, int(pushdown))
        print("Optimizer", summary["optimizer"])
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(version, checks, mixed)
    return qualification_exit(checks, mixed, summary.get("optimizer"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--optimizer", action="store_true")
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    try:
        sys.exit(run(parser.parse_args()))
    except (
        OSError,
        RuntimeError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
        StopIteration,
    ) as error:
        print(f"Incomplete qualification: {error!r}", file=sys.stderr)
        sys.exit(2)
