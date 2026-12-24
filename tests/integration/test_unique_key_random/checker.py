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
from collections import Counter, defaultdict, namedtuple
from dataclasses import dataclass, field

INF = float("inf")

# kind: insert, delete or read.
# outcome: ok; rejected (no effect); maybe (may have taken effect); lost (as maybe, and `end` is INF until settled).
# rows: {key: [values]}. An INSERT lists a repeated key's values in block order, a DELETE has none,
# a read has every key it covered.
Op = namedtuple("Op", "kind start end outcome rows")
Violation = namedtuple("Violation", "rule key time why")


@dataclass
class History:
    conflict_action: str
    ops: list = field(default_factory=list)
    # One per quiet moment: {how the table was read: its (key, value) rows, or their count}.
    checkpoints: list = field(default_factory=list)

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
        data["ops"] = [Op(*op[:4], {int(k): v for k, v in op[4].items()}) for op in data["ops"]]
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

    def broken(self, rule, op, why):
        self.violations.append(Violation(rule, self.key, op.end, why))

    def check(self):
        self.check_reads()
        self.check_comeback()
        self.check_silent_replacement()
        self.check_sequential_writes()
        if self.action == "abort":
            self.check_two_winners()
        return self.violations

    def check_reads(self):
        source = {v: op for op in self.writes for v in op.rows[self.key]}
        # Negated: `before` then gives the first end among the writes that began after a moment.
        removals = Latest((-w.start, -w.end) for w in self.removers if w.outcome == "ok")

        for read in self.reads:
            values = read.rows[self.key]
            if len(values) > 1:
                self.broken("duplicate-key", read, f"one read returned the values {values}")
            if not values and self.surely_live(read.start, read.end):
                self.broken("lost-key", read, "a read missed a live key")
            for v in values:
                insert = source.get(v)
                if insert is None or insert.start > read.end:
                    self.broken("stale-value", read, f"value {v} was not inserted yet, or never")
                elif insert.outcome == "rejected":
                    self.broken("rejected-row", read, f"value {v} is from a rejected INSERT")
                elif v != self.kept(insert):
                    self.broken("owned-key", read, f"value {v} is the wrong copy of a repeated key")
                elif -removals.before(-insert.end) < read.start:
                    self.broken("stale-value", read, f"value {v} was removed before the read began")
                elif self.action == "ignore" and self.surely_live(insert.start, insert.end):
                    self.broken("existing-row-lost", read, f"value {v} was inserted while the key was live")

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
                self.broken("comeback", shown, f"value {v} was missing from an earlier read")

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
                    self.broken("silent-replacement", read, f"value {other} became {v} without a write that removes it")

    def check_two_winners(self):
        for n, second in enumerate(self.accepted):
            for i in range(n - 1, -1, -1):
                first = self.accepted[i]
                if self.delete_ends.before(second.end) > first.start:
                    break  # a DELETE may separate them, and `second` from all earlier ones
                if self.delete_ends.before(max(first.end, second.end)) <= first.start:
                    values = first.rows[self.key] + second.rows[self.key]
                    self.broken("two-winners", second, f"the INSERTs of {values} both succeeded")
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
                    self.broken("owned-key", read, f"a read returned {v}, expected one of {expected}")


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
            yield Violation("paths-disagree", None, INF, f"`{name}` and `{names[0]}` differ: {diff}")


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
            found.append(Violation("owned-key", min(op.rows), op.end, "an INSERT that repeats a key was accepted"))
        elif op.outcome == "rejected" and not repeats and all(keys[k].surely_absent(op.start, op.end) for k in op.rows):
            found.append(
                Violation("false-rejection", min(op.rows), op.end, f"none of the keys {list(op.rows)} was live")
            )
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
    """The first violations, each with the last operations on its key. Reads that repeat the previous one are left out."""
    zero = min((op.start for op in history.ops), default=0)
    lines = [f"{len(violations)} violations, `{history.conflict_action}`"]
    for violation in violations[:5]:
        lines.append(f"{violation.rule}: key {violation.key} at {violation.time - zero:.6f} s: {violation.why}")
        shown, last_read = [], None
        for op in sorted((op for op in history.ops if violation.key in op.rows), key=lambda op: op.start):
            values = op.rows[violation.key]
            if op.start > violation.time or (op.kind == "read" and values == last_read and op.end != violation.time):
                continue
            last_read = values if op.kind == "read" else None
            shown.append(f"    {op.start - zero:.6f} .. {op.end - zero:.6f} {op.kind} {values} {op.outcome}")
        lines += shown[-20:]
    return "\n".join(lines)


if __name__ == "__main__":
    saved = History.load(sys.argv[1])
    broken = check(saved)
    print(explain(saved, broken))
    print(dict(activity(saved)))
    sys.exit(bool(broken))
