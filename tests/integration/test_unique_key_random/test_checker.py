"""The checker on handmade and simulated histories. No server is needed."""

import random

import pytest

from .checker import INF, History, Op, check, explain

ACTIONS = ("overwrite", "ignore", "abort")


def insert(start, end, *values, outcome="ok"):
    return Op("insert", start, end, outcome, {0: list(values)})


def delete(start, end, outcome="ok"):
    return Op("delete", start, end, outcome, {0: []})


def read(start, end, *values):
    return Op("read", start, end, "ok", {0: list(values)})


def rules(action, ops, checkpoints=()):
    return {v.rule for v in check(History(action, list(ops), list(checkpoints)))}


# rule, conflict action, a history that breaks the rule, a similar one that is correct
# fmt: off
CASES = [
    ("duplicate-key", "overwrite",
     [insert(1, 2, 10), insert(3, 4, 11), read(5, 6, 10, 11)],
     [insert(1, 2, 10), insert(3, 4, 11), read(5, 6, 11)]),
    ("stale-value", "overwrite",  # replaced before the read
     [insert(1, 2, 10), insert(3, 4, 11), read(5, 6, 10)],
     [insert(1, 2, 10), insert(3, 5.5, 11), read(5, 6, 10)]),
    ("stale-value", "abort",  # never inserted
     [insert(1, 2, 10), read(5, 6, 99)],
     [insert(1, 2, 10), read(5, 6, 10)]),
    ("lost-key", "ignore",
     [insert(1, 2, 10), read(3, 4)],
     [insert(1, 2, 10), delete(3.5, 5), read(3, 4)]),
    ("lost-key", "abort",  # the row an INSERT was refused for is visible once it returns
     [insert(1, 5, 10), insert(2, 3, 11, outcome="rejected"), read(3.5, 4)],
     [insert(1, 5, 10), insert(2, 3, 11, outcome="rejected"), read(2.5, 4)]),
    ("comeback", "overwrite",
     [insert(1, 2, 10), delete(2.5, 6, "maybe"), read(3, 4), read(5, 7, 10)],
     [insert(1, 2, 10), delete(2.5, 6, "maybe"), read(3, 4, 10), read(5, 7)]),
    ("silent-replacement", "ignore",
     [insert(1, 9, 10), insert(1, 9, 11), read(2, 3, 10), read(4, 5, 11)],
     [insert(1, 9, 10), insert(1, 9, 11), read(2, 3, 10), delete(3, 4), read(4, 5, 11)]),
    ("existing-row-lost", "ignore",
     [insert(1, 2, 10), insert(3, 4, 11), read(5, 6, 11)],
     [insert(1, 2, 10), insert(3, 4, 11), read(5, 6, 10)]),
    ("two-winners", "abort",
     [insert(1, 3, 10), insert(2, 4, 11)],
     [insert(1, 3, 10), insert(2, 4, 11), delete(1, 5, "maybe")]),
    ("false-rejection", "abort",
     [insert(1, 2, 10), delete(3, 4), insert(5, 6, 11, outcome="rejected")],
     [insert(1, 2, 10), delete(3, 5.5), insert(5, 6, 11, outcome="rejected")]),
    ("rejected-row", "abort",
     [insert(1, 2, 10), insert(3, 4, 11, outcome="rejected"), read(5, 6, 11)],
     [insert(1, 2, 10), insert(3, 4, 11, outcome="rejected"), read(5, 6, 10)]),
    # The exact row is known when the writes of a key don't overlap. A repeated key keeps one copy.
    ("owned-key", "overwrite", [insert(1, 2, 10, 11), read(3, 4, 10)], [insert(1, 2, 10, 11), read(3, 4, 11)]),
    ("owned-key", "ignore", [insert(1, 2, 10, 11), read(3, 4, 11)], [insert(1, 2, 10, 11), read(3, 4, 10)]),
    ("owned-key", "abort", [insert(1, 2, 10, 11)], [insert(1, 2, 10, 11, outcome="rejected"), read(3, 4)]),
    ("owned-key", "overwrite",
     [insert(1, 2, 10), insert(3, 4, 11, outcome="maybe"), delete(5, 6), read(7, 8, 11)],
     [insert(1, 2, 10), insert(3, INF, 11, outcome="lost"), delete(5, 6), read(7, 8, 11)]),
    ("owned-key", "abort",
     [insert(1, 2, 10), insert(3, 4, 11, outcome="maybe"), read(5, 6, 11)],
     [insert(1, 2, 10), delete(2.5, 3), insert(3, 4, 11, outcome="maybe"), read(5, 6, 11)]),
]
# fmt: on


@pytest.mark.parametrize("rule, action, bad, good", CASES)
def test_rule(rule, action, bad, good):
    assert rule in rules(action, bad)
    assert rules(action, good) == set()


def test_settle():
    history = History("overwrite", [insert(s, INF, s, outcome="lost") for s in (1, 6)] + [insert(2, 3, 2)])
    history.settle([5, 9])
    assert [op.end for op in history.ops] == [5, 9, 3]


def test_checkpoint():
    rows = [(1, 10), (2, 20)]
    assert rules("overwrite", [], [{"range": rows, "point_lookup": rows[::-1], "count": 2}]) == set()
    assert rules("overwrite", [], [{"range": rows, "point_lookup": rows[:1]}]) == {"paths-disagree"}
    assert rules("overwrite", [], [{"range": rows, "count": 3}]) == {"paths-disagree"}


def test_explain(tmp_path):
    refused = "Code: 469. DB::Exception: key already exists"
    sends = [("insert-1", 3600, 3603, refused), ("insert-2", 3601, 3602, "ok")]
    insert = Op("insert", 3600, 3602, "ok", {1: [10], 2: [11]}, sends)
    read = Op("read", 3605, 3606, "ok", {1: [], 2: []}, [("select-3", 3605, 3606, "ok")])
    other = Op("insert", 3607, 3608, "ok", {3: [12, 13]}, [("insert-4", 3607, 3608, "ok")])
    kill = Op("kill -9 and restart", 3603.5, 3604.5, "ok", {})
    history = History("abort", [insert, read, other], events=[kill], clock_offset=0.25)
    history.save(tmp_path / "history.json")
    history = History.load(tmp_path / "history.json")
    assert (
        explain(history, check(history))
        == """\
5 violations in 2 groups, `abort`

lost-key, keys [1, 2]: a read missed a live key
owned-key, keys [1, 2]: a read returned None, expected one of {10}
  insert {1: [10], 2: [11]} ok
    01:00:00.250000 .. 01:00:03.250000 insert-1 Code: 469. DB::Exception: key already exists
    01:00:01.250000 .. 01:00:02.250000 insert-2 ok
  key 1:
> 01:00:00.250000 .. 01:00:02.250000 insert [10] ok, insert-1 Code: 469, insert-2 ok
  01:00:03.750000 .. 01:00:04.750000 kill -9 and restart
> 01:00:05.250000 .. 01:00:06.250000 read [] ok, select-3 ok

owned-key, keys [3]: an INSERT that repeats a key was accepted
  insert {3: [12, 13]} ok
    01:00:07.250000 .. 01:00:08.250000 insert-4 ok
  key 3:
  01:00:03.750000 .. 01:00:04.750000 kill -9 and restart
> 01:00:07.250000 .. 01:00:08.250000 insert [12, 13] ok, insert-4 ok"""
    )


def simulate(rng, action, bug=None):
    """Random overlapping operations on a model of one partition. As in the server, a write commits at one point,
    readers see it a little later, and a write returns only once it reads what it wrote or lost to."""
    plan, value = [], 0
    for _ in range(16):
        start = rng.uniform(0, 20)
        end = start + rng.uniform(0.1, 5)
        kind = rng.choices(["insert", "delete", "read"], [5, 2, 6])[0]
        rows = {}
        for key in rng.sample(range(2), rng.randint(1, 2)):
            value += 1
            rows[key] = [value] if kind == "insert" else []
        plan.append((rng.uniform(start, end), kind, start, end, rows))

    live, killed, history = {}, set(), []
    versions = [(0.0, {})]  # (visible from, live rows)

    def visible(time):
        return [rows for since, rows in versions if since <= time][-1]

    for point, kind, start, end, rows in sorted(plan, key=lambda p: p[0]):
        if kind == "read":
            shown = {key: [visible(point)[key]] if key in visible(point) else [] for key in range(2)}
            history.append(Op("read", start, end, "ok", shown))
            continue

        outcome = rng.choices(["ok", "maybe", "lost"], [92, 4, 4])[0]
        published = False
        if outcome != "ok" and rng.random() < 0.5:
            pass
        elif kind == "delete":
            # A row that is committed but not visible yet stays. A visible row that is already dead is a conflict:
            # the DELETE waits for the write that removed it.
            for key in rows:
                if key in visible(point):
                    if key in live:
                        del live[key]
                        killed.add(key)
                        published = True
                    else:
                        end = max(end, versions[-1][0])
        else:
            # The conflict check sees every committed row, visible or not.
            seen = visible(point) if bug == "abort-stale-probe" else live
            conflict = [k for k in rows if k in seen or (bug == "abort-counts-killed-rows" and k in killed)]
            rejected = action == "abort" and conflict
            if rejected and outcome == "ok":
                outcome = "rejected"
            if conflict and action != "overwrite" and bug != "returns-before-visible":
                end = max(end, versions[-1][0])
            for key, [v] in rows.items():
                if rejected and (bug != "abort-leaves-rows" or key in conflict):
                    continue
                if action == "ignore" and key in live and bug != "ignore-overwrites":
                    continue
                if action == "ignore" and key in killed and bug == "ignore-drops-new-key":
                    continue
                if action == "overwrite" and key in live and bug == "overwrite-ignores":
                    continue
                if key in live:
                    killed.add(key)
                live[key] = v
                published = True
        if published:
            since = max(versions[-1][0], rng.uniform(point, end))
            versions.append((since, dict(live)))
            end = max(end, since)
        history.append(Op(kind, start, INF if outcome == "lost" else end, outcome, rows))
    return history


@pytest.mark.parametrize("action", ACTIONS)
def test_simulated_correct_table(action):
    for seed in range(2000):
        assert rules(action, simulate(random.Random(seed), action)) == set(), f"seed {seed}"


BUGS = {
    "overwrite-ignores": ["overwrite"],
    "ignore-overwrites": ["ignore"],
    "ignore-drops-new-key": ["ignore"],
    "abort-stale-probe": ["abort"],
    "abort-counts-killed-rows": ["abort"],
    "abort-leaves-rows": ["abort"],
    "returns-before-visible": ["ignore", "abort"],
}


@pytest.mark.parametrize("bug, action", [(bug, action) for bug, actions in BUGS.items() for action in actions])
def test_simulated_bug(bug, action):
    assert any(rules(action, simulate(random.Random(seed), action, bug)) for seed in range(1000))
