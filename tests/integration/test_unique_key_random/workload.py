"""Concurrent writers, readers and disruptions on one UNIQUE KEY table, recorded as a history for the checker."""

import itertools
import logging
import random
import threading
import time
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

from .checker import INF, History, Op

WRITERS = 4
READERS = 2
# Keys 0 .. SHARED_KEYS - 1 are written by every writer. Each writer also owns a range that no other one writes.
SHARED_KEYS = 4
OWNED_KEYS = 30
ALL_KEYS = SHARED_KEYS + WRITERS * OWNED_KEYS
PARTITIONS = 4

# Everything the test varies. A table axis maps a value to SQL, an operation axis to how often it is drawn;
# but `background` is taken in turn, and `fault` is not drawn.
TABLE_AXES = {
    "conflict_action": {a: f"unique_key_conflict_action = '{a}'" for a in ("overwrite", "ignore", "abort")},
    "part_format": {
        "wide": "min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0",
        "compact": "min_bytes_for_wide_part = 10000000000",
    },
    "partitioning": {"none": "", "four": f"PARTITION BY toUInt64(k) % {PARTITIONS}"},
    "key_shape": {"uint64": ("UInt64", "{}"), "string": ("String", "'{:06}'")},
    "sort_order": {"key": "ORDER BY k", "prefix": "ORDER BY (k, v)", "other": "ORDER BY (v % 7, v)"},
    "granularity": {"64": "index_granularity = 64", "8192": "index_granularity = 8192"},
    "merge_algorithm": {
        "horizontal": "enable_vertical_merge_algorithm = 0",
        "vertical": "vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1",
    },
}
READ_PATHS = {
    "range": ("WHERE k >= {lo} AND k <= {hi}", {}),
    "prewhere": ("PREWHERE v > 0 WHERE k >= {lo} AND k <= {hi}", {}),
    "no_primary_key": ("WHERE k >= {lo} AND k <= {hi}", {"use_primary_key": 0, "use_skip_indexes": 0}),
    "point_lookup": ("WHERE k = {lo}", {}),
    "order_by_limit": ("WHERE k >= {lo} AND k <= {hi} ORDER BY k LIMIT {limit}", {}),
}
OPERATION_AXES = {
    "write": {"insert": 4, "delete_by_key": 1, "delete_by_range": 1},
    "insert_shape": {"one_block": 5, "repeated_key": 2, "repeated_block": 2},
    "partitions_hit": {"one": 1, "several": 1},
    "read_path": dict.fromkeys(READ_PATHS, 1),  # checkpoints also compare `count()`
    "background": {"optimize": 1, "optimize_final": 1, "stop_merges": 1},
    "fault": {"detach_attach": 1, "kill": 0, "repeated_kill": 0},  # one `kill -9` per run, or one every few seconds
}
LAYOUTS = {
    "wide_partitioned": {
        "conflict_action": "overwrite+ignore+abort",
        "part_format": "wide",
        "partitioning": "four",
        "key_shape": "uint64",
        "sort_order": "key",
        "granularity": "64",
        "merge_algorithm": "vertical",
        "fault": "detach_attach+kill",
    },
    "compact_single": {
        "conflict_action": "overwrite+ignore+abort",
        "part_format": "compact",
        "partitioning": "none",
        "key_shape": "string",
        "sort_order": "other",
        "granularity": "64",
        "merge_algorithm": "horizontal",
        "fault": "detach_attach+kill",
    },
}

IDLE_CONNECTION_SECONDS = 10  # well below the server's `keep_alive_timeout`
RESTART_SECONDS = 180  # sanitizer builds start slowly

UNKNOWN_TABLE = 60
VIOLATED_CONSTRAINT = 469
INSERT_WAS_DEDUPLICATED = 389
PART_IS_TEMPORARILY_LOCKED = 384
SERIALIZATION_ERROR = 650

query_numbers = itertools.count(1)  # one for all tables and rounds, so no query id is used twice

# What a correct server may answer to any statement. The operation may have taken effect. `run` allows some other codes
# for some statements.
ALLOWED_ERRORS = {
    57,  # TABLE_ALREADY_EXISTS: an ATTACH while an old query still holds the table
    218,  # TABLE_IS_DROPPED: a DETACH in flight
    236,  # ABORTED: a conflict with another write, or a DETACH in flight
}


def can_merge_vertically(layout):
    """A vertical merge needs wide parts, and `k` or `v` outside both the sorting key and the partition key."""
    if layout["part_format"] != "wide":
        return False
    return layout["sort_order"] == "key" or (layout["sort_order"] == "other" and layout["partitioning"] == "none")


def draw_layout(seed, pinned):
    """A random layout with all conflict actions. The same seed and pins always give the same one."""
    choices = {axis: list(values) for axis, values in TABLE_AXES.items()}
    choices["conflict_action"] = ["+".join(TABLE_AXES["conflict_action"])]
    choices["fault"] = ["detach_attach+kill", "detach_attach+repeated_kill"]
    choices.update((axis, [values]) for axis, values in pinned.items())
    layouts = [dict(zip(choices, values)) for values in itertools.product(*choices.values())]
    possible = [layout for layout in layouts if layout["merge_algorithm"] != "vertical" or can_merge_vertically(layout)]
    return random.Random(f"layout {seed}").choice(possible or layouts)


def choose_axes(layout, pinned):
    """The allowed values of each axis. `pinned` maps an axis to its only values, joined by `+`, as a layout does."""
    axes = {axis: list(values) for axis, values in {**TABLE_AXES, **OPERATION_AXES}.items()}
    layout = {**layout, **pinned}
    for axis, values in layout.items():
        for value in values.split("+"):
            assert value in axes[axis], f"{axis} is one of {axes[axis]}, not {value}"
        axes[axis] = values.split("+")
    if layout["merge_algorithm"] == "vertical":
        assert can_merge_vertically(layout), "no vertical merge is possible"
    if axes["partitioning"] == ["none"]:
        assert "one" in axes["partitions_hit"], "a table without partitions cannot hit several"
        axes["partitions_hit"] = ["one"]
    return axes


class Server:
    """Talks to the server, runs the threads, and knows when a lost connection is expected."""

    def __init__(self, node):
        self.node = node
        self.url = f"http://{node.ip_address}:8123/"
        self.thread = threading.local()
        self.up = threading.Event()
        self.up.set()
        self.last_start = -INF
        self.quiet_times = []  # when no query ran
        self.kills = []
        self.threads = []
        self.stop = threading.Event()
        self.errors = []

    def fail(self, message):
        self.errors.append(message)
        self.stop.set()

    def start(self, function, *args):
        """A thread whose exception fails the run."""

        def guarded():
            try:
                function(*args)
            except Exception:  # pylint: disable=broad-except
                self.fail(traceback.format_exc())

        thread = threading.Thread(target=guarded, daemon=True)
        self.threads.append(thread)
        thread.start()

    def join(self):
        self.stop.set()
        self.up.set()
        while self.threads:
            self.threads.pop().join()

    def query(self, sql, **settings):
        """(query id, error code, reply); 0 is success, and no code means no reply. Never retries."""
        query_id = f"{sql.split()[0].lower()}-{next(query_numbers):06}"
        settings = {"query_id": query_id, "enable_unique_key": 1, "async_insert": 0, "wait_end_of_query": 1, **settings}
        # A connection per query would run out of local ports, and the server closes an idle one.
        if getattr(self.thread, "last_use", -INF) <= max(time.monotonic() - IDLE_CONNECTION_SECONDS, self.last_start):
            self.thread.session = requests.Session()
        try:
            reply = self.thread.session.post(self.url, params=settings, data=sql, timeout=120)
        except requests.RequestException as e:
            return query_id, None, repr(e)
        # `requests` takes a reply that a kill cut off in its headers for a complete, empty one.
        if not reply.headers.keys() & {"Transfer-Encoding", "Content-Length"}:
            return query_id, None, f"cut off in its headers: {dict(reply.headers)}"
        self.thread.last_use = time.monotonic()
        code = 0 if reply.ok else int(reply.headers.get("X-ClickHouse-Exception-Code", -1))
        return query_id, code, reply.text

    def kill(self):
        self.query("SYSTEM FLUSH LOGS part_log")  # the checkpoint counts in it
        self.last_start = INF  # until the restart, any query may lose its connection
        self.up.clear()
        start = time.monotonic()
        self.node.stop_clickhouse(kill=True)
        self.quiet_times.append(time.monotonic())
        self.node.start_clickhouse(RESTART_SECONDS)
        self.last_start = time.monotonic()
        self.kills.append(Op("kill -9 and restart", start, self.last_start, "ok", {}))
        self.up.set()

    def wait_until_quiet(self):
        """A write keeps its query open until its transaction is resolved."""
        deadline = time.monotonic() + 120
        while running := self.ask("SELECT query FROM system.processes WHERE query_id != queryID()"):
            assert time.monotonic() < deadline, f"still running after 120 s: {running}"
            time.sleep(0.1)
        self.quiet_times.append(time.monotonic())

    def ask(self, sql, **settings):
        query_id, code, reply = self.query(sql, **settings)
        assert code == 0, f"{query_id} {sql}: {reply}"
        return reply.strip()


class Table:
    def __init__(self, server, name, axes, seed):
        self.server = server
        self.ask = server.ask
        self.name = name
        self.axes = axes
        [action] = axes["conflict_action"]
        self.seed = f"{seed} {action}"  # not the name, which has the number of the round
        self.history = History(action)
        self.used = Counter()  # (axis, value) of the operations that succeeded, or were rejected
        self.values = itertools.count(1)
        self.resenders = ThreadPoolExecutor(WRITERS)  # its threads keep their connections
        self.background = itertools.cycle(axes["background"])  # in turn: a slow server gets only a few of them
        self.key_type, self.key_format = self.sql("key_shape")

    def sql(self, axis):
        [value] = self.axes[axis]
        return TABLE_AXES[axis][value]

    def create(self):
        self.ask(f"DROP TABLE IF EXISTS {self.name} SYNC")
        self.ask(
            f"CREATE TABLE {self.name} (k {self.key_type}, v UInt64) ENGINE = MergeTree"
            f" {self.sql('partitioning')} {self.sql('sort_order')} UNIQUE KEY k SETTINGS old_parts_lifetime = 1,"
            # Until the next cleanup, the part of a rolled-back merge can block another merge.
            " cleanup_delay_period = 5, cleanup_delay_period_random_add = 0,"
            " cleanup_thread_preferred_points_per_iteration = 0, "
            + ", ".join(self.sql(a) for a in ("conflict_action", "part_format", "granularity", "merge_algorithm"))
            + (", non_replicated_deduplication_window = 10000" if "repeated_block" in self.axes["insert_shape"] else "")
        )

    def run(self, sql, used, **settings):
        """(operation without its rows, reply); no outcome means no effect."""
        start = time.monotonic()
        query_id, code, reply = self.server.query(sql, **settings)
        end = time.monotonic()
        answer = "ok" if code == 0 else f"no answer. {reply}" if code is None else reply.strip()[:300]
        op = Op(sql.split()[0].lower(), start, end, None, {}, [(query_id, start, end, answer)])
        rejected = code == VIOLATED_CONSTRAINT and sql.startswith("INSERT") and self.history.conflict_action == "abort"
        if code == 0 or rejected:
            self.used.update(used)
            return op._replace(outcome="rejected" if rejected else "ok"), reply
        if code == UNKNOWN_TABLE:
            time.sleep(0.01)  # don't spin while the table is detached
            return op, reply
        # A rolled-back merge leaves its part until the next cleanup, and a merge of the same parts gets the same name.
        if code == PART_IS_TEMPORARILY_LOCKED and sql.startswith("OPTIMIZE") and "will be deleted soon" in reply:
            return op, reply
        expected = (
            code in ALLOWED_ERRORS
            or (code is None and start < self.server.last_start)
            # A merge can pick a part whose own commit is then rolled back.
            or (code == SERIALIZATION_ERROR and sql.startswith("OPTIMIZE"))
        )
        if not expected:
            problem = "no answer" if code is None else f"unexpected answer {code}"
            self.server.fail(f"{self.name}: {problem} to {query_id} {sql[:300]}: {reply}")
        if code is None:
            return op._replace(outcome="lost", end=INF), reply
        return op._replace(outcome="maybe"), reply

    def record(self, op, rows):
        (self.history.ops if op.outcome else self.history.events).append(op._replace(rows=rows))
        return op.outcome

    def insert(self, keys, used, repeat_after=None):
        """`keys` are in block order. `repeat_after`: seconds until the same block is sent again."""
        rows = [(key, next(self.values)) for key in keys]
        values = ", ".join(f"({self.key_format.format(key)}, {value})" for key, value in rows)
        sql = f"INSERT INTO {self.name} (k, v) VALUES {values}"
        op = self.run(sql, used)[0] if repeat_after is None else self.insert_twice(sql, used, repeat_after)
        if op.outcome == "rejected" and ("partitions_hit", "several") in used:
            op = op._replace(outcome="maybe")  # other partitions may have been written
        return self.record(op, {key: [v for k, v in rows if k == key] for key, _ in rows})

    def insert_twice(self, sql, used, pause):
        """Deduplication makes the two sends one INSERT, which took effect before the first success returned. Not under
        `ignore`: a block whose rows were all dropped is not remembered, so the other send can still insert it."""

        def send_again():
            time.sleep(pause)
            self.server.up.wait()  # a retry of an INSERT that a restart interrupted
            return self.run(sql, used)[0]

        repeat = self.resenders.submit(send_again)
        ops = [self.run(sql, used)[0], repeat.result()]
        merged = ops[0]._replace(sends=ops[0].sends + ops[1].sends)
        self.server.up.wait()
        # Settle each send from its own start: the recorded operation keeps only the earlier one.
        quiet = self.server.quiet_times
        answers = [
            (o, s, min((t for t in quiet if t > s), default=INF) if e == INF else e) for _, s, e, o, *_ in ops if o
        ]
        if not answers:
            return merged
        # A refused INSERT had no effect, so the other one decides.
        outcomes = {o for o, _, _ in answers}
        outcome = next(o for o in ("ok", "lost", "maybe", "rejected") if o in outcomes)
        start = min(s for _, s, _ in answers)
        if outcome == "ok" and self.history.conflict_action != "ignore":
            end = min(e for o, _, e in answers if o == "ok")
        else:
            end = max(e for _, _, e in answers)
        return merged._replace(outcome=outcome, start=start, end=end)

    def delete(self, keys, condition, used):
        op, _ = self.run(f"DELETE FROM {self.name} WHERE {condition}", used)
        return self.record(op, {key: [] for key in keys})

    def read(self, path, lo, hi, limit=ALL_KEYS):
        """Reads the keys from `lo` to `hi`, both included. Returns the rows, or None if the read failed."""
        condition, settings = READ_PATHS[path]
        hi = lo if path == "point_lookup" else hi
        condition = condition.format(lo=self.key_format.format(lo), hi=self.key_format.format(hi), limit=limit)
        sql = f"SELECT k, v FROM {self.name} {condition} FORMAT TSV"
        op, reply = self.run(sql, [("read_path", path)], **settings)
        if op.outcome != "ok":
            return None
        rows = [tuple(map(int, line.split("\t"))) for line in reply.splitlines()]
        if path == "order_by_limit" and len(rows) == limit:
            hi = rows[-1][0]  # the rest was cut off
        covered = {key: [] for key in range(lo, hi + 1)}
        for key, value in rows:
            covered.setdefault(key, []).append(value)
        self.record(op._replace(kind="read"), covered)
        return rows

    def start(self):
        roles = [(self.write, n) for n in range(WRITERS)] + [(self.read_random, n) for n in range(READERS)]
        for role in roles + [(self.disrupt, 0)]:
            self.server.start(self.loop, *role)

    def loop(self, step, number):
        rng = random.Random(f"{self.seed} {step.__name__} {number}")
        live = set()  # a writer's own keys that are probably live; it only guides the choice of keys
        while True:
            self.server.up.wait()
            if self.server.stop.is_set():
                return
            step(rng, number, live)

    def draw(self, rng, axis):
        values = self.axes[axis]
        return rng.choices(values, [OPERATION_AXES[axis][value] for value in values])[0]

    def write(self, rng, number, live):
        shared = rng.random() < 0.5
        first = SHARED_KEYS + number * OWNED_KEYS
        keys = range(SHARED_KEYS) if shared else range(first, first + OWNED_KEYS)
        write = self.draw(rng, "write")
        if write == "insert":
            chosen = self.choose_keys_to_insert(rng, keys, shared, live)
            several = self.axes["partitioning"] == ["four"] and len({k % PARTITIONS for k in chosen}) > 1
            hit = "several" if several else "one"
            shape = self.draw(rng, "insert_shape")
            if shared and shape == "repeated_key":
                shape = "one_block"  # keeps the rules for shared keys simple
            if shape == "repeated_key":
                chosen.insert(rng.randrange(len(chosen) + 1), rng.choice(chosen))
            pause = rng.choice([0, rng.uniform(0, 0.3)]) if shape == "repeated_block" else None
            if self.insert(chosen, [("write", write), ("insert_shape", shape), ("partitions_hit", hit)], pause) == "ok":
                live.update(chosen)
        else:
            if write == "delete_by_key":
                chosen = rng.sample(keys, rng.randint(1, 3))
                condition = f"k IN ({', '.join(map(self.key_format.format, chosen))})"
            else:
                lo = rng.choice(keys)
                chosen = range(lo, min(lo + rng.randint(1, 15), keys[-1] + 1))
                condition = f"k >= {self.key_format.format(lo)} AND k <= {self.key_format.format(chosen[-1])}"
            if self.delete(chosen, condition, [("write", write)]) == "ok":
                live.difference_update(chosen)

        if rng.random() < 0.3:
            self.read(self.draw(rng, "read_path"), min(chosen), max(chosen))

    def choose_keys_to_insert(self, rng, keys, shared, live):
        if self.axes["partitioning"] == ["four"] and self.draw(rng, "partitions_hit") == "one":
            keys = keys[rng.randrange(PARTITIONS) :: PARTITIONS]
        count = rng.randint(1, 3 if shared else 12)
        if shared or self.history.conflict_action != "abort":
            return rng.sample(keys, min(len(keys), count))
        # Under `abort` one live key rejects the whole INSERT, so most take none and a few take one.
        absent, present = [k for k in keys if k not in live], [k for k in keys if k in live]
        chosen = rng.sample(absent, min(len(absent), count))
        if present and (not chosen or rng.random() < 0.2):
            chosen.append(rng.choice(present))
        return chosen

    def read_random(self, rng, _number, _live):
        keys = rng.choice([SHARED_KEYS, ALL_KEYS])
        lo, hi = sorted(rng.choices(range(keys), k=2)) if rng.random() < 0.7 else (0, keys - 1)
        self.read(self.draw(rng, "read_path"), lo, hi, rng.randint(1, ALL_KEYS))

    def disrupt(self, rng, _number, _live):
        time.sleep(rng.uniform(0.05, 0.5))
        if "detach_attach" in self.axes["fault"] and rng.random() < 0.25:
            self.detach_attach(rng.uniform(0, 0.5))
        elif (background := next(self.background)) == "stop_merges":
            self.stop_merges(rng.uniform(0, 2))
        else:
            self.optimize(background)

    def stop_merges(self, pause):
        self.run(f"SYSTEM STOP MERGES {self.name}", [])
        time.sleep(pause)
        if self.optimize("optimize_final") == "maybe":  # refused, so they are stopped
            self.used["background", "stop_merges"] += 1
        self.run(f"SYSTEM START MERGES {self.name}", [])  # a restart starts them too

    def optimize(self, background):
        final = "FINAL" if background == "optimize_final" else ""
        return self.run(f"OPTIMIZE TABLE {self.name} {final}", [("background", background)])[0].outcome

    def detach_attach(self, pause=0.0):
        detach, _ = self.run(f"DETACH TABLE {self.name}", [])
        time.sleep(pause)
        # Refused while an old query holds the table. After a restart the table is attached already.
        attach = self.run_until_ok(f"ATTACH TABLE IF NOT EXISTS {self.name}", [("fault", "detach_attach")])
        self.history.events.append(
            attach._replace(kind="detach and attach", start=detach.start, sends=detach.sends + attach.sends)
        )

    def run_until_ok(self, sql, used):
        """Within 120 s, counted anew after each restart. Returns the last try."""
        start = time.monotonic()
        while True:
            self.server.up.wait()  # `join` sets it too, so this ends when a restart fails
            op, _ = self.run(sql, used)
            if op.outcome == "ok":
                return op
            if self.server.errors or (self.server.stop.is_set() and self.server.last_start == INF):
                return op  # the run failed, or the restart
            assert time.monotonic() < max(start, self.server.last_start) + 120, f"{sql} did not succeed in 120 s"
            time.sleep(0.05)

    def checkpoint(self):
        """With the threads stopped: every read path, in several states that must hold the same rows."""
        views = {}
        self.read_all(views, "as left by the writers", range(0, ALL_KEYS, 5))
        self.run_until_ok(f"OPTIMIZE TABLE {self.name} FINAL", [("background", "optimize_final")])
        self.read_all(views, "after OPTIMIZE FINAL", range(1, ALL_KEYS, 5))
        if "detach_attach" in self.axes["fault"]:
            self.detach_attach()
        self.read_all(views, "after DETACH / ATTACH", range(2, ALL_KEYS, 5))
        self.history.checkpoints.append(views)

        assert self.ask(f"CHECK TABLE {self.name}", check_query_single_value_result=1) == "1"
        assert self.ask(f"SELECT count() FROM system.mutations WHERE table = '{self.name}' AND NOT is_done") == "0"
        if self.axes["merge_algorithm"] == ["vertical"]:
            assert self.count_in_part_log("merge_algorithm = 'Vertical'"), "no vertical merge ran"
        if "repeated_block" in self.axes["insert_shape"]:
            assert self.count_in_part_log(f"error = {INSERT_WAS_DEDUPLICATED}"), "no block was deduplicated"

    def count_in_part_log(self, condition):
        self.ask("SYSTEM FLUSH LOGS part_log")
        table = (
            f"table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{self.name}')"
        )
        count = int(self.ask(f"SELECT count() FROM system.part_log WHERE {table} AND {condition}"))
        logging.info("%s: %s parts in part_log with %s", self.name, count, condition)
        return count

    def read_all(self, views, when, sample):
        """A query per key is slow, so only the keys in `sample` are looked up. The others are as `range` has them."""
        rows = {path: self.read(path, 0, ALL_KEYS - 1) for path in READ_PATHS if path != "point_lookup"}
        rows["point_lookup"] = [row for key in sample for row in self.read("point_lookup", key, key)]
        rows["point_lookup"] += [row for row in rows["range"] if row[0] not in sample]
        rows["count"] = int(self.ask(f"SELECT count() FROM {self.name}", optimize_trivial_count_query=1))
        views.update({f"{path} {when}": result for path, result in rows.items()})
