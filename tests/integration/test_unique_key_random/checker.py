#!/usr/bin/env python3
"""Finds results that no correct UNIQUE KEY table could give, in a history of concurrent operations.

It knows logical keys, values, times, outcomes and the conflict action, and nothing about SQL or table layouts.
A write takes effect once between its start and its end. Every inserted value is unique, so a read names its INSERT.

To check a saved history again: python3 checker.py <history.json>
"""

import bisect
import itertools
import json
import sys
import time
from collections import Counter, defaultdict, namedtuple
from dataclasses import dataclass, field
from datetime import datetime, timezone

INF = float("inf")

# kind: insert, delete or read.
# outcome: ok; rejected (no effect); maybe (may have taken effect); lost (as maybe, and `end` is INF until settled).
# rows: {key: [values]}. An INSERT lists a repeated key's values in block order, a DELETE has none,
# a read has every key it covered.
# sends: what the client sent for it, as (query id, start, end, answer). Only for the message.
Op = namedtuple("Op", "kind start end outcome rows sends", defaults=[()])
# op: what broke the rule. against: the write it contradicts, if the rule knows one.
Violation = namedtuple("Violation", "rule key time why op against")


@dataclass
class History:
    conflict_action: str
    ops: list = field(default_factory=list)
    # One per quiet moment: {how the table was read: its (key, value) rows, or their count}.
    checkpoints: list = field(default_factory=list)
    # For the message, not for the rules: kills, DETACH with ATTACH, and writes that had no effect.
    events: list = field(default_factory=list)
    clock_offset: float = field(default_factory=lambda: time.time() - time.monotonic())  # from monotonic to Unix time

    def settle(self, quiet_times):
        """A lost write took effect before the first moment after its start when the server ran nothing, or never."""
        for i, op in enumerate(self.ops):
            if op.end == INF:
                self.ops[i] = op._replace(end=min(t for t in quiet_times if t > op.start))

    def save(self, path):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(vars(self), f)

    @staticmethod
    def load(path):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        for name in ("ops", "events"):
            data[name] = [Op(*op[:4], {int(k): v for k, v in op[4].items()}, op[5]) for op in data[name]]
        return History(**data)


class Latest:
    """Of the points (x, y), the largest y with x below a limit."""

    def __init__(self, points):
        points = sorted(points)
        self.xs = [x for x, _ in points]
        self.best = list(itertools.accumulate((y for _, y in points), max))

    def before(self, limit):
        i = bisect.bisect_left(self.xs, limit)
        return self.best[i - 1] if i else -INF


class KeyHistory:
    """The operations on one key, and the rules that need only them."""

    def __init__(self, key, ops, action):
        self.key = key
        self.action = action
        self.violations = []
        ops = sorted(ops, key=lambda op: op.start)
        self.reads = [op for op in ops if op.kind == "read"]
        self.writes = [op for op in ops if op.kind != "read"]
        self.inserts = [op for op in self.writes if op.kind == "insert" and op.outcome != "rejected"]
        self.accepted = [op for op in self.inserts if op.outcome == "ok"]
        self.deletes = [op for op in self.writes if op.kind == "delete"]
        self.source = {v: op for op in self.writes for v in op.rows[key]}
        # The writes that end a row's life.
        self.removers = self.deletes + (self.inserts if action == "overwrite" else [])

        self.delete_ends = Latest((d.start, d.end) for d in self.deletes)
        self.remover_ends = Latest((w.start, w.end) for w in self.removers)
        self.insert_ends = Latest((i.start, i.end) for i in self.inserts)
        self.finished_deletes = Latest((d.end, d.start) for d in self.deletes if d.outcome == "ok")
        # An INSERT refused for this key alone proves, as an accepted one does, that the key is live once it returns.
        refused = [w for w in self.writes if w.outcome == "rejected" and len(w.rows) == 1 and len(w.rows[key]) == 1]
        self.visible = Latest((i.end, i.start) for i in self.accepted + refused)

    def surely_live(self, start, end):
        """An INSERT showed before `start` that the key is live, and no DELETE could have taken effect since it began."""
        inserted = self.visible.before(start)
        return inserted > -INF and self.delete_ends.before(end) <= inserted

    def surely_absent(self, start, end):
        """No INSERT could have added the key, or a DELETE that ended before `start` followed them all."""
        inserted = self.insert_ends.before(end)
        return inserted == -INF or inserted < self.finished_deletes.before(start)

    def kept(self, insert):
        """The copy that stays when the INSERT repeats the key."""
        return insert.rows[self.key][-1 if self.action == "overwrite" else 0]

    def broken(self, rule, op, why, against=None):
        self.violations.append(Violation(rule, self.key, op.end, why, op, against))

    def check(self):
        self.check_reads()
        self.check_comeback()
        self.check_silent_replacement()
        self.check_sequential_writes()
        if self.action == "abort":
            self.check_two_winners()
        return self.violations

    def check_reads(self):
        # Negated: `before` then gives the first end among the writes that began after a moment.
        removals = Latest((-w.start, -w.end) for w in self.removers if w.outcome == "ok")

        for read in self.reads:
            values = read.rows[self.key]
            if len(values) > 1:
                latest = max((self.source[v] for v in values if v in self.source), key=lambda w: w.start, default=None)
                self.broken("duplicate-key", read, f"one read returned the values {values}", latest)
            if not values and self.surely_live(read.start, read.end):
                inserted = self.visible.before(read.start)
                proof = next(w for w in self.writes if w.start == inserted)
                self.broken("lost-key", read, "a read missed a live key", proof)
            for v in values:
                insert = self.source.get(v)
                if insert is None or insert.start > read.end:
                    self.broken("stale-value", read, f"value {v} was not inserted yet, or never", insert)
                elif insert.outcome == "rejected":
                    self.broken("rejected-row", read, f"value {v} is from a rejected INSERT", insert)
                elif v != self.kept(insert):
                    self.broken("owned-key", read, f"value {v} is the wrong copy of a repeated key", insert)
                elif (removed := -removals.before(-insert.end)) < read.start:
                    remover = next(w for w in self.removers if w.end == removed)
                    self.broken("stale-value", read, f"value {v} was removed before the read began", remover)
                elif self.action == "ignore" and self.surely_live(insert.start, insert.end):
                    self.broken("existing-row-lost", read, f"value {v} was inserted while the key was live", insert)

    def check_comeback(self):
        """Once a read that began after the INSERT returned misses its value, no later read may show it."""
        starts = [r.start for r in self.reads]
        last_shown = {v: r for r in self.reads for v in r.rows[self.key]}
        for insert in self.inserts:
            v = self.kept(insert)
            if v not in last_shown:
                continue
            shown = last_shown[v]
            between = self.reads[bisect.bisect_right(starts, insert.end) : bisect.bisect_left(starts, shown.start)]
            if any(r.end < shown.start and v not in r.rows[self.key] for r in between):
                self.broken("comeback", shown, f"value {v} was missing from an earlier read", insert)

    def check_silent_replacement(self):
        """A value may change between two reads only if a write that removes it could have taken effect in between.
        For each read, the latest earlier read with another value is enough: it leaves the least time for such a write.
        """
        reads = sorted((r for r in self.reads if len(r.rows[self.key]) == 1), key=lambda r: r.end)
        # Of the reads that ended before the current one began: {value: their latest start}, for the two latest values.
        latest, passed = {}, 0
        for read in sorted(reads, key=lambda r: r.start):
            while reads[passed].end < read.start:
                v = reads[passed].rows[self.key][0]
                latest[v] = max(reads[passed].start, latest.get(v, -INF))
                if len(latest) > 2:
                    del latest[min(latest, key=latest.get)]
                passed += 1
            v = read.rows[self.key][0]
            for other, start in latest.items():
                if other != v and self.remover_ends.before(read.end) <= start:
                    why = f"value {other} became {v} without a write that removes it"
                    self.broken("silent-replacement", read, why, self.source.get(v))

    def check_two_winners(self):
        for n, second in enumerate(self.accepted):
            for i in range(n - 1, -1, -1):
                first = self.accepted[i]
                if self.delete_ends.before(second.end) > first.start:
                    break  # a DELETE may separate them, and `second` from all earlier ones
                if self.delete_ends.before(max(first.end, second.end)) <= first.start:
                    values = first.rows[self.key] + second.rows[self.key]
                    self.broken("two-winners", second, f"the INSERTs of {values} both succeeded", first)
                    break

    def check_sequential_writes(self):
        """When no two writes of a key overlap, as for a key one writer owns, the rows it can have are known exactly."""
        if any(b.start < a.end for a, b in zip(self.writes, self.writes[1:])):
            return
        possible = [{None}]  # the values the key can have after each write, None is no row
        for w in self.writes:
            before = possible[-1]
            if w.outcome == "rejected":
                after = before
            elif w.kind == "delete":
                after = {None}
            elif self.action == "overwrite":
                after = {self.kept(w)}
            elif self.action == "ignore":
                after = {self.kept(w) if v is None else v for v in before}
            else:
                after = {self.kept(w)} if None in before else before
            possible.append(after if w.outcome == "ok" else before | after)

        starts = [w.start for w in self.writes]
        ends = [w.end for w in self.writes]
        for read in self.reads:
            first, last = bisect.bisect_left(ends, read.start), bisect.bisect_left(starts, read.end)
            expected = set().union(*possible[first : last + 1])
            for v in read.rows[self.key] or [None]:
                if v not in expected:
                    why = f"a read returned {v}, expected one of {expected}"
                    self.broken("owned-key", read, why, self.writes[first - 1] if first else None)


def check_checkpoint(views):
    """Every way to read a quiet table gives the same rows."""
    names = list(views)
    expected = sorted(map(tuple, views[names[0]]))
    for name in names[1:]:
        if isinstance(views[name], int):
            same, diff = views[name] == len(expected), [views[name], len(expected)]
        else:
            rows = sorted(map(tuple, views[name]))
            same, diff = rows == expected, sorted(set(rows) ^ set(expected))[:10]
        if not same:
            yield Violation("paths-disagree", None, INF, f"`{name}` and `{names[0]}` differ: {diff}", None, None)


def check(history):
    """The violations, at most one per rule and key, the earliest first."""
    ops_by_key = defaultdict(list)
    for op in history.ops:
        for key in op.rows:
            ops_by_key[key].append(op)
    keys = {key: KeyHistory(key, ops, history.conflict_action) for key, ops in ops_by_key.items()}

    found = [v for key in keys.values() for v in key.check()]
    for op in history.ops:
        if op.kind != "insert" or history.conflict_action != "abort":
            continue
        repeats = any(len(values) > 1 for values in op.rows.values())
        if op.outcome == "ok" and repeats:
            why = "an INSERT that repeats a key was accepted"
            found.append(Violation("owned-key", min(op.rows), op.end, why, op, None))
        elif op.outcome == "rejected" and not repeats and all(keys[k].surely_absent(op.start, op.end) for k in op.rows):
            why = f"none of the keys {list(op.rows)} was live"
            found.append(Violation("false-rejection", min(op.rows), op.end, why, op, None))
    for views in history.checkpoints:
        found.extend(check_checkpoint(views))

    first = {}
    for violation in sorted(found, key=lambda v: v.time):
        first.setdefault((violation.rule, violation.key), violation)
    return list(first.values())


def activity(history):
    """Counts the kinds, the outcomes, and per key: an INSERT that overlaps an earlier one, an accepted INSERT of a live
    key (`conflict`) or of a deleted one (`reused`). A key's writes are taken in the order they began."""
    count = Counter(op.outcome for op in history.ops if op.outcome != "ok")
    count.update(op.kind for op in history.ops)
    state, last_insert_end = {}, {}
    for op in sorted(history.ops, key=lambda op: op.start):
        if op.kind == "read":
            continue
        for key in op.rows:
            if op.kind == "insert":
                previous_end = last_insert_end.get(key, -INF)
                count["overlapping"] += op.start < previous_end
                last_insert_end[key] = max(op.end, previous_end)
                if op.outcome == "ok":
                    count["conflict"] += state.get(key) == "live"
                    count["reused"] += state.get(key) == "deleted"
                    state[key] = "live"
            elif op.outcome == "ok" and key in state:
                state[key] = "deleted"
    return count


def explain(history, violations):
    """Violations that share a write or a key are one group. The first groups, each with the rules it broke, what was sent,
    and the last operations on one of its keys. `>` marks those that contradict each other. Reads that repeat the
    previous one are left out."""

    def clock(moment):
        """As in clickhouse-server.log."""
        if moment == INF:
            return "no end"
        return datetime.fromtimestamp(moment + history.clock_offset, timezone.utc).strftime("%H:%M:%S.%f")

    entries = []
    for violation in violations:
        suspects = [op for op in (violation.against, violation.op) if op and op.kind != "read"]
        for entry in entries:
            known = [op for v in entry for op in (v.against, v.op)]
            if any(v.key == violation.key for v in entry) or any(op is k for op in suspects for k in known):
                entry.append(violation)
                break
        else:
            entries.append([violation])

    lines = [f"{len(violations)} violations in {len(entries)} groups, `{history.conflict_action}`"]
    for entry in entries[:5]:
        first = entry[0]
        lines.append("")
        for rule in dict.fromkeys(v.rule for v in entry):
            same = [v for v in entry if v.rule == rule]
            keys = "" if first.key is None else f", keys {sorted(v.key for v in same)}"
            lines.append(f"{rule}{keys}: {same[0].why}")
        if first.key is None:
            continue
        marked = [first.op, first.against]
        for op in marked:
            if op and op.kind != "read":
                lines.append(f"  {op.kind} {op.rows} {op.outcome}")
                lines += [f"    {clock(start)} .. {clock(end)} {id} {answer}" for id, start, end, answer in op.sends]

        shown, last_read = [], None
        for op in sorted(history.ops + history.events, key=lambda op: op.start):
            values = op.rows.get(first.key)
            if op.start > first.time or (op.rows and values is None):
                continue
            mark = any(op is m for m in marked)
            if op.outcome is None:  # it matters only if its value was read
                mark = bool(set(values) & set(first.op.rows[first.key]))
                if not mark:
                    continue
            if op.kind == "read" and values == last_read and not mark:
                continue
            if op.rows:
                last_read = values if op.kind == "read" else None
            line = f"{'>' if mark else ' '} {clock(op.start)} .. {clock(op.end)} {op.kind}"
            if op.rows:
                line += f" {values} {op.outcome or 'no effect'}"
            shown.append(line + "".join(f", {id} {answer.split('.')[0]}" for id, _, _, answer in op.sends))
        lines.append(f"  key {first.key}:")
        lines += [line for line in shown[:-14] if line[0] == ">"][-2:] + shown[-14:]
    if len(entries) > 5:
        lines += ["", f"{len(entries) - 5} more groups are left out"]
    return "\n".join(lines)


if __name__ == "__main__":
    saved = History.load(sys.argv[1])
    broken = check(saved)
    print(explain(saved, broken))
    print(dict(activity(saved)))
    sys.exit(bool(broken))
