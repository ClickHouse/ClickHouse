"""Fault scenarios. Each is a function of `make`, which creates a cluster, and `slow`, a factor for sanitizer builds.

The load client compares every consumed record with what was acknowledged. A scenario also has to show that it tested something:
records were acknowledged and consumed before, during and after the fault, and the fault had the effect that it should have.
"""
import http.client
import json
import shutil
import signal
import struct
import subprocess
import threading
import time

from cluster import OFFSET
from wire import Client

SCENARIOS = {}

# Plain producers do not repeat a batch with an unknown result. It can be stored once or not at all.
IDEMPOTENT = True


def scenario(function):
    SCENARIOS[function.__name__] = function
    return function


class Load:
    """Load in the background. `stop` returns its result after all consumers have received everything."""

    def __init__(self, cluster, slow=1, **options):
        self.cluster, self.slow = cluster, slow
        options = {"producers": 8, "consumers": 32, "batch": 5, "rate": 20, "seconds": 100000, "drain": 90 * slow,
                   "idempotent": IDEMPOTENT, "faults": True, "in_flight": 5, "timeout": 10 * slow, **options}
        self.process = cluster.start_load(**options)
        self.output = {}
        self.reader = threading.Thread(target=self._read)
        self.reader.start()
        self.progress("the load to start")

    def _read(self):
        self.output["out"], self.output["err"] = self.process.communicate()

    def rows(self):
        for replica in self.cluster.replicas:
            try:
                return max(int(r.query("SELECT count() FROM kafka_log", timeout=10)) for r in [replica])
            except (OSError, RuntimeError):
                continue
        return -1

    def progress(self, what, timeout=60, extra=50):
        """Waits until more records are stored."""
        start, first = time.monotonic(), None
        while True:
            assert self.process.poll() is None, f"The load ended before {what}: {self.output}"
            rows = self.rows()
            first = rows if first is None and rows >= 0 else first
            if first is not None and rows >= first + extra:
                return round((time.monotonic() - start) * 1000)
            assert time.monotonic() - start < timeout, f"No progress while waiting for {what}"
            time.sleep(0.02)

    def stop(self, timeout=200, expect_violations=False, max_delay=20):
        """Consumers must have received every record within `max_delay` seconds."""
        assert self.process.poll() is None, f"The load ended before the scenario: {self.output}"
        self.process.send_signal(signal.SIGINT)
        self.reader.join(timeout)
        if self.reader.is_alive():
            self.process.kill()
            raise AssertionError("The load did not stop")
        assert self.output["out"], f"The load failed: {self.output['err'][:1500]}"
        result = json.loads(self.output["out"])
        if expect_violations:
            assert self.process.returncode == 1 and result["violations"], "The checker did not notice anything"
            return {"violations": result["violations"]}
        assert self.process.returncode == 0, f"{result['violations']} violations: {self.output['err'][:1500]}"
        assert result["produced"] > 0 and result["consumed"] > 0, "Nothing was tested"
        assert result["e2e_ms"][2] < 1000 * max_delay * self.slow, f"Consumers were stalled: {result}"
        return {k: result[k] for k in ("produced", "consumed", "errors", "error_codes", "reconnects", "duplicates", "ack_ms", "e2e_ms") if result[k]}


def drop_replica(on, name, replicas_left, timeout):
    """Refused until the session of the dead replica has expired."""
    deadline = time.monotonic() + timeout
    while on.query("SELECT total_replicas FROM system.replicas WHERE table = 'kafka_log'") != str(replicas_left):
        on.query(f"SYSTEM DROP REPLICA '{name}' FROM TABLE kafka_log", ignore_error=True)
        assert time.monotonic() < deadline, "The replica cannot be dropped"
        time.sleep(0.5)


def duplicate_batches(replica):
    return int(replica.query("SELECT sum(value) FROM system.events WHERE event = 'KafkaProtocolDuplicateBatches'"))


def freeze_writers(c, slow, until=lambda: True, **options):
    """At least 4 times, and until the case that the scenario is about has happened."""
    load = Load(c, slow, producers=32, rate=0, produce_to=f"{c.a.host},{c.b.host}", timeout=1 * slow, **options)
    for i in range(20):
        for replica in (c.a, c.b):
            replica.signal(signal.SIGSTOP)
            time.sleep(1.5 * slow)
            replica.signal(signal.SIGCONT)
            load.progress("the next freeze")
        if i >= 3 and until():
            break
    return load


@scenario
def reader_killed(make, slow):
    """Consumers continue in seconds. Repeated, because it depends on the merges that the kill interrupts."""
    with make(partitions=4) as c:
        load = Load(c, slow)
        for _ in range(4):
            c.b.restart()
            load.progress("the next kill")
        result = load.stop(max_delay=10)
        assert result["reconnects"] >= 4
        return result


@scenario
def writer_killed(make, slow):
    """Producers move to the other replica and repeat batches with an unknown result."""
    with make(partitions=8) as c:
        load = Load(c, slow, producers=16, rate=0, produce_to=f"{c.a.host},{c.b.host}")
        for _ in range(3):
            c.a.restart()
            load.progress("the next kill")
        result = load.stop()
        assert result["reconnects"] > 0
        return result


@scenario
def writer_frozen(make, slow):
    """The writer stops for longer than the client waits, so batches are repeated elsewhere, then it finishes the old requests."""
    with make(partitions=8) as c:
        repeated = lambda: sum(duplicate_batches(r) for r in c.replicas)
        result = freeze_writers(c, slow, until=lambda: not IDEMPOTENT or repeated(), idempotent=IDEMPOTENT).stop()
        assert result["reconnects"] >= 32
        if IDEMPOTENT:
            result["not_stored_again"] = repeated()
            assert result["not_stored_again"] > 0, "No batch arrived twice"
        return result


@scenario
def writer_loses_its_session(make, slow):
    """The writer stops for longer than its Keeper session, and then continues as if nothing had happened."""
    with make(partitions=8) as c:
        # Clients must give up before the server continues, also in slow builds.
        load = Load(c, slow, producers=16, rate=0, produce_to=f"{c.a.host},{c.b.host}", timeout=5)
        for _ in range(2):
            c.a.signal(signal.SIGSTOP)
            time.sleep(15)
            c.a.signal(signal.SIGCONT)
            load.progress("the next freeze")
            # It still stores what was in its sockets. The next freeze would delay these records once more.
            deadline = time.monotonic() + 30 * slow
            while c.a.query("SELECT count() FROM system.processes WHERE query_kind = 'Insert'") != "0":
                assert time.monotonic() < deadline, "The inserts do not end"
            c.b.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
            # Its consumers get the backlog now. The end of the log is only known once everything before it can be read.
            from wire import Client
            client = Client(c.a.host, timeout=60)
            for partition in range(8):
                while client.offsets(partition)[0]:
                    assert time.monotonic() < deadline, "The frozen server does not catch up"
                    time.sleep(0.1)
            time.sleep(2)
        result = load.stop(max_delay=25)
        assert result["reconnects"] >= 8
        return result


@scenario
def checker_notices_repeated_batches(make, slow):
    """Negative control for `writer_frozen`: the same retries without producer ids must be reported."""
    with make(partitions=8) as c:
        return freeze_writers(c, slow, idempotent=True, hide_ids=True).stop(expect_violations=True)


@scenario
def keeper_leader_killed(make, slow):
    with make(partitions=4) as c:
        load = Load(c, slow, produce_to=f"{c.a.host},{c.b.host}")
        recovery = []
        for _ in range(3):
            leader = c.keeper_leader()
            assert leader, "No Keeper leader"
            leader.stop(kill=True)
            recovery.append(load.progress("a new leader"))
            leader.start()
            load.progress("the next kill")
        return {"writes_resumed_ms": recovery, **load.stop()}


@scenario
def keeper_down(make, slow):
    """No quorum for longer than a session. Writes fail, consumers and SQL continue with what is there."""
    from wire import Client
    with make(partitions=4, session_timeout_ms=10000) as c:
        load = Load(c, slow)
        for replica in c.replicas:  # Both must know their position before the outage.
            client = Client(replica.host)
            while (first := client.offsets(timestamp=-2))[0]:
                time.sleep(0.1)
        first = first[1]
        for keeper in c.keepers[:2]:
            keeper.stop(kill=True)
        time.sleep(1)
        before = load.rows()
        time.sleep(11)
        after = load.rows()
        # The insert that was in flight stays here with an unknown status. SQL shows it, consumers must not get it yet.
        in_flight = 8 * 5
        assert 0 < before <= after <= before + in_flight, f"The outage had no effect, or SQL needs Keeper: {before} records, then {after}"
        for replica in c.replicas:
            client = Client(replica.host)
            assert client.read(first, 1), f"Old records cannot be read on {replica.name}"
            assert client.offsets()[0], "Nobody can know the end without Keeper"
            error, end, _, _ = client.fetch(first)
            assert error == 0 and client.read(end - 1, 1), "New records cannot be read"
        for keeper in c.keepers[:2]:
            keeper.start()
        resumed = load.progress("writes after the outage", timeout=120)
        result = load.stop(max_delay=40)
        return {"writes_resumed_ms": resumed, **result}


@scenario
def commit_status_unknown(make, slow):
    """Keeper commits an insert and the connection breaks before the answer."""
    with make(partitions=4) as c:
        load = Load(c, slow)
        for _ in range(15):
            c.a.query("SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op")
            load.progress("the next failure", extra=20)
        result = load.stop()
        enabled = c.a.query("SELECT count() FROM system.fail_points WHERE name = 'replicated_merge_tree_commit_zk_fail_after_op' AND enabled")
        assert enabled == "0", "The failpoint was not reached"
        return result


@scenario
def replication_interrupted(make, slow):
    with make(partitions=4, buckets=2) as c:
        load = Load(c, slow, produce_to=f"{c.a.host},{c.b.host}")
        for i in range(10):
            what = "FETCHES" if i % 2 else "REPLICATION QUEUES"
            c.b.query(f"SYSTEM STOP {what} kafka_log")
            load.progress("the next interruption")
            c.b.query(f"SYSTEM START {what} kafka_log")
            c.a.query("OPTIMIZE TABLE kafka_log SETTINGS alter_sync = 0", ignore_error=True)
        return load.stop()


@scenario
def requests_across_buckets(make, slow):
    with make(partitions=16, buckets=8) as c:
        load = Load(c, slow, per_request=8, per_fetch=8, rate=5)
        for _ in range(6):
            c.a.query("SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_after_op")
            load.progress("the next failure", extra=400)
            c.b.query("OPTIMIZE TABLE kafka_log SETTINGS alter_sync = 0", ignore_error=True)
        return load.stop(max_delay=5)


@scenario
def schema_changes(make, slow):
    with make(partitions=4) as c:
        load = Load(c, slow)
        for i in range(4):
            c.a.query(f"ALTER TABLE kafka_log ADD COLUMN extra{i} UInt64 DEFAULT ordinal", alter_sync=2)
            load.progress("the next change")
        c.a.query("ALTER TABLE kafka_log DROP COLUMN extra0", alter_sync=2, mutations_sync=2)
        load.progress("the next change")
        c.a.query("ALTER TABLE kafka_log MODIFY COLUMN extra1 String", alter_sync=2, mutations_sync=2)
        load.progress("the end")
        return load.stop()


@scenario
def writer_disk_lost(make, slow):
    """What `acks=all` is for: the disk of a writer is gone for good, and no confirmed record with it. Then the replica is created again."""
    with make(replicas=3, partitions=4) as c:
        others = c.replicas[1:]
        load = Load(c, slow, producers=16, rate=0, acks=-1, produce_to=",".join(r.host for r in c.replicas),
                    consume_from=",".join(r.host for r in others))
        c.a.stop(kill=True)
        shutil.rmtree(c.a.root / "data")
        # A batch that only the lost replica had is given up when its session has expired.
        resumed = load.progress("writes without the lost replica", timeout=90 * slow, extra=2000)
        drop_replica(c.b, "r1", replicas_left=2, timeout=60 * slow)
        c.a.start()
        c.create(replicas=[c.a])
        load.progress("writes with the new replica", timeout=90 * slow, extra=2000)
        result = load.stop(max_delay=40)
        c.sync()
        contents = {r.query("SELECT count(), sum(cityHash64(_block_number, ordinal, value)) FROM kafka_log") for r in c.replicas}
        assert len(contents) == 1, contents
        return {"writes_resumed_ms": resumed, **result}


@scenario
def rolling_restart(make, slow):
    """An upgrade: replicas stop properly, one after another. Clients move to the others."""
    with make(replicas=3, partitions=4) as c:
        hosts = ",".join(r.host for r in c.replicas)
        load = Load(c, slow, producers=16, acks=-1, produce_to=hosts, consume_from=hosts)
        for _ in range(2):
            for replica in c.replicas:
                replica.restart(kill=False)
                load.progress("the next restart", timeout=90 * slow)
        result = load.stop()
        assert result["reconnects"] >= 16
        return result


def follow(c, partition, offset, stopping, log, errors):
    """Reads `payments` from any replica that answers, after `stopping` up to the latest offset."""
    i, client, end = partition, None, None
    try:
        while True:
            try:
                client = client or Client(c.replicas[i % len(c.replicas)].host)
                if end is None and stopping.is_set():
                    error, latest = client.offsets(partition, "payments")
                    if error:
                        raise OSError(error)
                    end = latest
                if end is not None and offset >= end:
                    return
                error, _, _, records = client.fetch_many({partition: offset}, topic="payments", wait_ms=100)[partition]
                assert error != 1, f"The offset {offset} is out of range"
                if error:
                    raise OSError(error)
            except (OSError, struct.error):
                i, client = i + 1, None
                time.sleep(0.1)
                continue
            log += records
            offset = records[-1][0] + 1 if records else offset
    except BaseException as error:  # noqa: BLE001
        errors.append(repr(error))


@scenario
def sql_inserts_while_servers_die(make, slow):
    """SQL inserts next to producers. An insert that fails is repeated with its token on the other replica, and stored once."""
    with make(partitions=2) as c:
        load, stop, errors, repeats, acknowledged = Load(c, slow), threading.Event(), [], [], []

        def insert(worker):
            number = 0
            while not stop.is_set():
                rows = [f"{worker}-{number}-{i}" for i in range(5)]
                sql = "INSERT INTO kafka_log (topic, partition_id, value) VALUES " + ", ".join(f"('payments', {i % 2}, '{v}')" for i, v in enumerate(rows))
                for attempt in range(1000):
                    try:
                        c.replicas[(worker + attempt) % 2].query(sql, timeout=20 * slow, insert_deduplication_token=f"{worker}-{number}",
                                                                 async_insert=worker % 2, wait_for_async_insert=1)
                        break
                    except (OSError, RuntimeError, http.client.HTTPException):
                        repeats.append(number)
                        time.sleep(0.1)
                else:
                    errors.append(f"{sql} was never stored")
                    return
                acknowledged.extend(rows)
                number += 1

        logs, stopping = ([], []), threading.Event()
        readers = [threading.Thread(target=follow, args=(c, p, 0, stopping, logs[p], errors)) for p in (0, 1)]
        workers = [threading.Thread(target=insert, args=(i,)) for i in range(8)]
        for thread in readers + workers:
            thread.start()
        try:
            for replica in (c.a, c.b, c.a, c.b):
                replica.restart()
                load.progress("the next kill")
        finally:
            stop.set()
            for thread in workers:
                thread.join()
            c.sync()
            stopping.set()
            for thread in readers:
                thread.join(60 * slow)
        assert not errors and not any(t.is_alive() for t in readers), errors or "A reader is stuck"
        assert repeats, "No insert failed"
        for p, log in enumerate(logs):
            assert [o for o, _ in log] == sorted({o for o, _ in log}), "Offsets are not in order"
            stored = c.a.query(f"SELECT {OFFSET} AS o, value FROM kafka_log WHERE topic = 'payments' AND partition_id = {p} ORDER BY o").splitlines()
            read = [f"{o}\t{v.decode()}" for o, v in log]
            assert stored == read, f"{'The end is' if read == stored[:len(read)] else 'Records in the middle are'} missing. Of {len(stored)} records the consumer has not got {[(i, r) for i, r in enumerate(stored) if r not in set(read)][:10]}, " \
                                   f"and got others: {[r for r in read if r not in set(stored)][:10]}"
        assert sorted(v.decode() for log in logs for _, v in log) == sorted(acknowledged)
        return {"rows": len(acknowledged), "repeated_inserts": len(repeats), **load.stop()}


@scenario
def writer_never_returns(make, slow):
    """With `acks=1` a dead server can have the only copy of a record. Consumers wait, until the operator drops the replica."""
    from wire import Client, encode_batch
    with make() as c:
        a, b = Client(c.a.host), Client(c.b.host)
        base = a.produce({0: encode_batch([b"first"])})[0][1]
        b.read(base, 1)
        c.b.query("SYSTEM STOP FETCHES kafka_log")
        assert a.produce({0: encode_batch([b"lost"])})[0][0] == 0
        c.a.stop(kill=True)
        c.b.query("SYSTEM START FETCHES kafka_log")
        deadline = time.monotonic() + 60 * slow
        while b.produce({0: encode_batch([b"behind"])})[0][0] != 0:
            assert time.monotonic() < deadline, "No writes"
            time.sleep(0.1)
        for _ in range(3):
            assert not b.fetch(base + 1)[3], "Read past a record that can come back"
        drop_replica(c.b, "r1", replicas_left=1, timeout=60 * slow)
        start = time.monotonic()
        while not (batches := b.fetch(base + 1)[3]):
            assert time.monotonic() - start < 120 * slow, "Consumers still wait"
        assert [value for _, value in batches] == [b"behind"], batches
        return {"continued_ms": round((time.monotonic() - start) * 1000)}


@scenario
def one_bucket_stalls(make, slow):
    """A gap in one bucket must not hold up the others."""
    from wire import Client, encode_batch
    with make(partitions=16, buckets=2) as c:
        hashes = c.a.query("SELECT cityHash64('orders', number::Int32) % 2 FROM numbers(16)").split("\n")
        stalled, other = hashes.index("0"), hashes.index("1")
        a, b = Client(c.a.host), Client(c.b.host)
        base = {p: a.produce({p: encode_batch([b"first"])})[p][1] for p in (stalled, other)}
        for p in base:
            b.read(base[p], 1, p)
        c.b.query("SYSTEM STOP FETCHES kafka_log")
        a.produce({stalled: encode_batch([b"gap"])})
        for p in base:
            assert b.produce({p: encode_batch([b"behind"])})[p][0] == 0
        assert [v for _, v in b.read(base[other] + 1, 1, other)] == [b"behind"]
        for _ in range(3):
            assert not b.fetch(base[stalled] + 1, stalled)[3], "Read past a gap"
        c.b.query("SYSTEM START FETCHES kafka_log")
        assert [v for _, v in b.read(base[stalled] + 1, 2, stalled)] == [b"gap", b"behind"]


@scenario
def checker_works(make, slow):
    """Negative control: one missing record and one duplicate must be reported."""
    outcome = {}
    for kind in ("missing", "duplicate"):
        with make() as c:
            c.load(producers=2, consumers=0, batch=100, records=5000)
            c.a.query("ALTER TABLE kafka_log DELETE WHERE _block_number = (SELECT max(_block_number) - 2 FROM kafka_log) AND ordinal = 7", mutations_sync=2, allow_nondeterministic_mutations=1) \
                if kind == "missing" else c.a.query("INSERT INTO kafka_log SELECT * FROM kafka_log LIMIT 1")
            c.sync()
            c.b.restart()
            p = subprocess.run(c.load_command(mode="replay", consumers=16, seconds=2), capture_output=True, text=True)
            assert p.returncode == 1 and "VIOLATION" in p.stderr, f"The checker did not notice a {kind} record: {p.stdout}"
            outcome[kind] = "detected"
    return outcome
