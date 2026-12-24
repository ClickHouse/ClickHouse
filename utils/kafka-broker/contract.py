"""Contract tests: small, exact, and each about one promise. They use the protocol directly.

Every function gets a running cluster with its tables empty. Most share one cluster, see `check.py`.
"""
import glob
import os
import socket
import ssl
import struct
import time
from pathlib import Path

from cluster import BLOCK, KAFKA, OFFSET
from wire import GZIP, LZ4, OUT_OF_RANGE, SNAPPY, STORAGE_ERROR, ZSTD, Client, codecs, compress, encode_batch, nullable, snappy_block, varint

TESTS = []


def test(**cluster_options):
    def decorate(function):
        function.cluster_options = cluster_options
        TESTS.append(function)
        return function
    return decorate


def values(prefix, count):
    return [f"{prefix}{i}".encode() for i in range(count)]


def put(client, items, partition=0, **options):
    error, base = client.produce({partition: encode_batch(items, **options)})[partition]
    assert error == 0, f"Produce error {error}"
    return [(base + i, v) for i, v in enumerate(items)]


def eventually(call, what, timeout=20):
    deadline = time.monotonic() + timeout
    while True:
        try:
            result = call()
            if result:
                return result
        except (OSError, RuntimeError):
            pass
        assert time.monotonic() < deadline, f"Timed out: {what}"
        time.sleep(0.05)


@test()
def replicas_agree(c):
    a, b = Client(c.a.host), Client(c.b.host)
    log = put(a, values("a", 3)) + put(b, values("b", 2)) + put(a, values("c", 1))
    log.sort()
    assert a.read(log[0][0], len(log)) == b.read(log[0][0], len(log)) == log


@test()
def offset_below_the_log_is_out_of_range(c):
    """After `TRUNCATE` a consumer with an old offset must learn that records are gone."""
    client = Client(c.b.host)
    old = put(Client(c.a.host), values("old", 5))
    client.read(old[0][0], 5)
    c.a.query("TRUNCATE TABLE kafka_log", alter_sync=2)
    new = put(Client(c.a.host), values("new", 2))
    eventually(lambda: client.fetch(new[0][0])[3], "the new records")
    # The replica may first have to find its position again. In the meantime it can still have all records, but it must not skip any.
    answers = []
    eventually(lambda: answers.append(client.fetch(old[1][0])) or answers[-1][0] == OUT_OF_RANGE, "the error")
    assert all(error in (OUT_OF_RANGE, STORAGE_ERROR) or not found or found == (old[1:] + new)[:len(found)] for error, _, _, found in answers), answers
    eventually(lambda: client.offsets(timestamp=-2) == (0, new[0][0]), "the earliest offset")
    assert client.read(new[0][0], 2) == new


@test()
def offset_above_the_log_is_not_silently_accepted(c):
    """The offsets of a table that was dropped and created again start over. An old cursor must not wait and then skip records."""
    for i in range(5):
        old = put(Client(c.a.host), values(f"old{i}", 2))
    Client(c.b.host).read(old[0][0], 2)
    for replica in c.replicas:
        replica.query("DROP TABLE kafka_log SYNC")
    c.create()
    new = put(Client(c.a.host), values("new", 2))
    client = Client(c.b.host)
    eventually(lambda: client.fetch(new[0][0])[3], "the new records")
    error, _, _, records = client.fetch(old[-1][0] + 1)
    assert error == OUT_OF_RANGE, (error, records)


@test()
def lagging_replica_does_not_reset_consumers(c):
    """An offset that exists elsewhere but not yet here is not out of range, or `auto.offset.reset` would move the cursor."""
    a, b = Client(c.a.host), Client(c.b.host)
    first = put(a, values("first", 1))
    b.read(first[0][0], 1)
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    ahead = put(a, values("ahead", 3))
    for _ in range(3):
        error, _, _, records = b.fetch(ahead[-1][0] + 1)
        assert error != OUT_OF_RANGE and not records, (error, records)
    c.b.query("SYSTEM START FETCHES kafka_log")
    assert b.read(ahead[0][0], 3) == ahead


@test()
def part_lost_everywhere_is_reported(c):
    """ClickHouse replaces a part that no replica has with an empty one. Consumers continue, and an operator can see the loss."""
    a = Client(c.a.host)
    for replica in c.replicas:
        replica.query("SYSTEM STOP MERGES kafka_log")
    batches = [put(a, values(f"batch{i}-", 2)) for i in range(3)]
    c.sync()
    lost = batches[1][0][0] >> 20 & (1 << 27) - 1
    for replica in c.replicas:
        part = replica.query(f"SELECT name FROM system.parts WHERE table = 'kafka_log' AND active AND min_block_number = {lost}")
        path = replica.query(f"SELECT path FROM system.parts WHERE table = 'kafka_log' AND name = '{part}'")
        replica.stop(kill=True)
        import shutil
        shutil.rmtree(path)
    for replica in c.replicas:
        replica.start()
    eventually(lambda: c.b.query(f"SELECT count() FROM system.parts WHERE table = 'kafka_log' AND active AND min_block_number <= {lost} AND max_block_number >= {lost}") == "1",
               "the empty part", 60)
    assert Client(c.b.host).read(batches[0][0][0], 4) == batches[0] + batches[2]
    lost_parts = [int(r.query("SELECT lost_part_count FROM system.replicas WHERE table = 'kafka_log'")) for r in c.replicas]
    assert max(lost_parts) == 1, f"The loss is not reported: {lost_parts}"


@test(partitions=1024)
def all_partitions_in_one_fetch(c):
    a = Client(c.a.host)
    record = put(a, values("x", 1), partition=1000)
    result = a.fetch_many({p: 0 for p in range(1024)} | {1000: record[0][0]})
    assert result[1000][3] == record


@test()
def rejected_batch_does_not_affect_others(c):
    """A constraint of the table rejects one batch. The other batches of the same insert must be stored."""
    from concurrent.futures import ThreadPoolExecutor
    c.a.query("ALTER TABLE kafka_log ADD CONSTRAINT no_poison CHECK value != 'poison'", alter_sync=2)
    clients = [Client(c.a.host) for _ in range(24)]
    for _ in range(5):
        with ThreadPoolExecutor(24) as pool:
            errors = list(pool.map(lambda i: clients[i].produce({0: encode_batch([b"poison" if i == 0 else b"good"])})[0][0], range(24)))
        assert errors[0] not in (0, STORAGE_ERROR), f"The rejected batch needs an error that is not retriable, got {errors[0]}"
        assert not any(errors[1:]), f"Other producers failed: {errors}"


@test()
def values_and_order_survive(c):
    a = Client(c.a.host)
    log = put(a, [None, b"", b"\0\xff" * 100] + values("v", 2000))
    c.a.query("OPTIMIZE TABLE kafka_log FINAL")
    c.sync()
    assert Client(c.b.host).read(log[0][0], len(log)) == log


@test()
def keys_and_headers_survive(c):
    """Bytes, and the difference between null and empty. Headers keep their order, and a name can repeat."""
    raw = bytes(range(256))
    records = [
        (None, None, []),
        (b"", b"", [(b"", None), (b"", b"")]),
        (raw, raw, [(b"trace", raw), (b"trace", None), (b"another", b""), (b"trace", b"last")]),
        (b"tombstone", None, []),
        ("\u6f22\u5b57".encode(), b"x" * 100_000, [(f"h{i}".encode(), b"v" * i) for i in range(200)]),
    ]
    keys, items, headers = zip(*records)
    base = put(Client(c.a.host), items, keys=keys, headers=headers)[0][0]
    expected = [(base + i, *record) for i, record in enumerate(records)]
    c.sync()
    assert Client(c.b.host).read(base, len(records), whole=True) == expected
    c.b.restart()  # Now they come from the table and not from the buffer.
    assert Client(c.b.host).read(base, len(records), whole=True, timeout=60) == expected


@test()
def both_timestamps_are_kept(c):
    """The one of the message comes from the producer and can be anything. The one of the insert comes from the server."""
    begin = int(time.time() * 1000)
    for stamp in (1, 1_000_000_000_000, begin + 86400_000):
        put(Client(c.a.host), values("x", 2), timestamp=stamp)
    end = int(time.time() * 1000)
    c.a.query("OPTIMIZE TABLE kafka_log FINAL", alter_sync=2)
    c.sync()
    for r in c.replicas:
        rows = [row.split("\t") for row in r.query(
            "SELECT timestamp_ms, toUnixTimestamp64Milli(inserted_at) FROM kafka_log ORDER BY _block_number, ordinal").splitlines()]
        assert [int(row[0]) for row in rows] == [x for x in (1, 1_000_000_000_000, begin + 86400_000) for _ in range(2)]
        inserted = [int(row[1]) for row in rows]
        assert begin <= inserted[0] and inserted == sorted(inserted) and inserted[-1] <= end, (begin, inserted, end)


@test()
def malformed_requests_do_not_hurt(c):
    import socket
    import struct
    for frame in (b"\xff\xff\xff\xff", struct.pack(">i", 1 << 30), struct.pack(">ihhih", 10, 0, 3, 1, 4), b"GET / HTTP/1.1\r\n\r\n",
                  struct.pack(">ihhih", 14, 99, 0, 1, 4) + b"wire"):
        with socket.create_connection((c.a.host, 19092), timeout=10) as s:
            s.sendall(frame)
            s.shutdown(socket.SHUT_WR)
            assert s.recv(100) == b"", frame
    a = Client(c.a.host)
    good = encode_batch(values("x", 2))
    for bad in (b"", good[:30], good[:-1], good[:70] + b"\x01" + good[71:], encode_batch([])):
        assert a.produce({0: bad})[0][0] != 0
    assert a.fetch(-5)[0] == OUT_OF_RANGE
    assert put(a, values("ok", 1))


def insert_sql(value, count=1):
    return f"INSERT INTO kafka_log SELECT 'orders', 0, generateUUIDv7(), number, 0, now64(3), NULL, '{value}', [] FROM numbers({count})"


@test(keepers=1)
def insert_that_keeper_never_saw_is_not_consumed(c):
    """The commit fails, and so does the check whether it did. The writer keeps the part, but it will be removed later."""
    from concurrent.futures import ThreadPoolExecutor
    a, b = Client(c.a.host), Client(c.b.host)
    log = put(a, values("before", 2))
    assert a.read(log[0][0], 2) == b.read(log[0][0], 2) == log
    c.a.query("SYSTEM ENABLE FAILPOINT rmt_commit_part_pause_before_multi")
    c.a.query("SYSTEM ENABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault")
    with ThreadPoolExecutor(1) as pool:
        insert = pool.submit(c.a.query, insert_sql("phantom"), True, 60, insert_keeper_max_retries=1)
        c.a.query("SYSTEM WAIT FAILPOINT rmt_commit_part_pause_before_multi PAUSE")
        c.keepers[0].restart()
        c.a.query("SYSTEM DISABLE FAILPOINT rmt_commit_part_pause_before_multi")
        answer = insert.result()
    c.a.query("SYSTEM DISABLE FAILPOINT replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault")
    assert "UNKNOWN_STATUS_OF_INSERT" in answer, answer
    assert c.a.query("SELECT count() FROM kafka_log WHERE value = 'phantom'") == "1", "The failure was not reproduced"
    eventually(lambda: c.b.query("INSERT INTO kafka_log SELECT 'orders', 0, generateUUIDv7(), 0, 0, now64(3), NULL, 'after', []") == "", "writes on B")
    at, seen, deadline = log[0][0], [], time.monotonic() + 6
    while time.monotonic() < deadline:
        error, _, _, records = a.fetch(at)
        seen += records
        at = seen[-1][0] + 1 if seen else at
    assert b"phantom" not in [v for _, v in seen], f"A consumer got a record that is stored nowhere else: {seen}"


@test()
def insert_without_quorum_is_not_consumed(c):
    """A block with a pending quorum can still be withdrawn."""
    from concurrent.futures import ThreadPoolExecutor
    a = Client(c.a.host)
    log = put(a, values("before", 2))
    a.read(log[0][0], 2)
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    with ThreadPoolExecutor(1) as pool:
        insert = pool.submit(c.a.query, insert_sql("pending"), True, 60, insert_quorum=2, insert_quorum_parallel=1, insert_quorum_timeout=20000)
        eventually(lambda: c.a.query("SELECT count() FROM kafka_log WHERE value = 'pending'") == "1", "the local part")
        for _ in range(5):
            _, _, _, records = a.fetch(log[-1][0] + 1)
            assert not records, f"Consumed before the quorum: {records}"
        c.b.query("SYSTEM START FETCHES kafka_log")
        assert insert.result() == ""
    assert [v for _, v in a.read(log[-1][0] + 1, 1)] == [b"pending"]


@test()
def row_policy_rejects_a_batch_before_it_is_stored(c):
    """Otherwise the producer gets an error for a stored batch and repeats it."""
    c.a.query("CREATE ROW POLICY hide ON kafka_log USING topic != 'orders' TO ALL")
    assert Client(c.a.host).produce({0: encode_batch(values("x", 1))})[0][0] != 0
    c.a.query("DROP ROW POLICY hide ON kafka_log")
    assert c.a.query("SELECT count() FROM kafka_log") == "0"


# --- idempotent producers and quorum ---

OUT_OF_ORDER, DUPLICATE, OLD_EPOCH, UNKNOWN_PRODUCER, FEW_REPLICAS, FEW_REPLICAS_AFTER_APPEND = 45, 46, 47, 59, 19, 20


class Idempotent:
    def __init__(self, client):
        error, self.id, self.epoch = client.init_producer_id()
        assert error == 0 and self.id >= 0 and self.epoch == 0

    def send(self, client, sequence, items, partition=0, epoch=None, **options):
        """error, offset"""
        batch = encode_batch(items, self.id, self.epoch if epoch is None else epoch, sequence)
        return client.produce({partition: batch}, **options)[partition]


@test()
def repeated_batch_is_stored_once(c):
    """On the same replica, on the other one, and after a restart of both. The answer is always the original offset."""
    a, b = Client(c.a.host), Client(c.b.host)
    p = Idempotent(a)
    first = p.send(a, 0, values("a", 3))
    second = p.send(b, 3, values("b", 2))
    assert first[0] == second[0] == 0 and first[1] < second[1]
    for client in (a, b, a):
        assert p.send(client, 0, values("a", 3)) == first
        assert p.send(client, 3, values("b", 2)) == second
    for replica in c.replicas:
        replica.restart()
    a, b = Client(c.a.host), Client(c.b.host)
    eventually(lambda: p.send(b, 3, values("b", 2)) == second, "the original offset after a restart")
    eventually(lambda: p.send(a, 5, values("c", 1))[0] == 0, "the next batch")
    assert [v for _, v in a.read(first[1], 6)] == values("a", 3) + values("b", 2) + values("c", 1)
    c.sync()
    assert c.a.query("SELECT count() FROM kafka_log") == c.b.query("SELECT count() FROM kafka_log") == "6"


@test()
def wrong_sequences_are_rejected(c):
    a, b = Client(c.a.host), Client(c.b.host)
    p = Idempotent(a)
    assert p.send(a, 5, values("x", 1))[0] == UNKNOWN_PRODUCER, "The start is missing"
    for i in range(7):
        assert p.send((a, b)[i % 2], i, values(f"v{i}-", 1))[0] == 0
    for client in (a, b):
        assert p.send(client, 8, values("x", 1))[0] == OUT_OF_ORDER, "A gap"
        assert p.send(client, 0, values("x", 1))[0] == DUPLICATE, "Too old to know its offset"
    assert p.send(b, 0, values("new", 1), epoch=1)[0] == 0
    assert p.send(a, 7, values("x", 1))[0] == OLD_EPOCH
    assert p.send(a, 0, values("other", 1), partition=0, epoch=2)[0] == 0
    c.sync()
    assert c.b.query("SELECT count() FROM kafka_log") == "9"


@test()
def concurrent_retries_on_both_replicas_are_stored_once(c):
    from concurrent.futures import ThreadPoolExecutor
    clients = [Client(r.host) for r in c.replicas for _ in range(8)]
    p = Idempotent(clients[0])
    with ThreadPoolExecutor(len(clients)) as pool:
        for i in range(20):
            answers = list(pool.map(lambda client: p.send(client, i, values(f"v{i}-", 1)), clients))
            offsets = {offset for error, offset in answers if not error}
            assert len(offsets) == 1 and {e for e, _ in answers} <= {0, STORAGE_ERROR}, answers
    c.sync()
    assert c.a.query("SELECT count(), uniqExact(value) FROM kafka_log") == "20\t20"


@test()
def sequence_wraps_around(c):
    a = Client(c.a.host)
    p = Idempotent(a)
    assert p.send(a, 0, values("x", 1))[0] == 0
    name = c.a.query("SELECT name FROM system.zookeeper WHERE path = '/kafka_log/kafka_producers'")
    assert name == f"orders:0:{p.id}"
    # Move the state near the end of the sequences. The other replica reads it from Keeper.
    c.b.query(f"INSERT INTO system.zookeeper (name, path, value) VALUES ('{name}', '/kafka_log/kafka_producers', '1 0 {2**31 - 5} 3 0')")
    b = Client(c.b.host)
    assert p.send(b, 2**31 - 2, values("y", 4))[0] == 0
    assert p.send(b, 2, values("z", 1))[0] == 0
    assert p.send(a, 3, values("z", 1))[0] == 0


sequence_wraps_around.cluster_options = {"server_config": "<allow_zookeeper_write>1</allow_zookeeper_write>"}


@test()
def acks_all_waits_for_the_other_replica(c):
    from concurrent.futures import ThreadPoolExecutor
    a, other, b = Client(c.a.host), Client(c.a.host), Client(c.b.host)
    p = Idempotent(a)
    assert p.send(a, 0, values("ok", 1), acks=-1)[0] == 0
    assert c.b.query("SELECT count() FROM kafka_log") == "1", "Acknowledged before it was on two replicas"
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(p.send, a, 1, values("slow", 1), acks=-1, timeout_ms=3000)
        eventually(lambda: c.a.query("SELECT count() FROM kafka_log") == "2", "the local part")
        start = time.monotonic()
        plain = put(other, values("plain", 1))
        assert time.monotonic() - start < 2, "A producer with acks=1 waited for the quorum of another one"
        assert waiting.result()[0] == FEW_REPLICAS_AFTER_APPEND
    assert p.send(a, 1, values("slow", 1), acks=-1)[0] == FEW_REPLICAS_AFTER_APPEND, "Still on one replica"
    c.b.query("SYSTEM START FETCHES kafka_log")
    result = eventually(lambda: (lambda r: r if r[0] == 0 else None)(p.send(a, 1, values("slow", 1), acks=-1)), "the quorum")
    assert result[1] < plain[0][0]
    assert [v for _, v in b.read(0, 3)] == [b"ok0", b"slow0", b"plain0"]


@test()
def acks_all_fails_without_the_other_replica(c):
    a = Client(c.a.host)
    p = Idempotent(a)
    c.b.stop(kill=True)
    eventually(lambda: c.a.query("SELECT active_replicas FROM system.replicas WHERE table = 'kafka_log'") == "1", "the loss of B", 30)
    assert p.send(a, 0, values("x", 1), acks=-1)[0] == FEW_REPLICAS
    assert c.a.query("SELECT count() FROM kafka_log") == "0"
    assert p.send(a, 0, values("x", 1), acks=1)[0] == 0


# --- the listener ---

@test()
def config_reload_changes_the_endpoint(c):
    old = Client(c.a.host)
    assert old.produce({3: encode_batch(values("x", 1))})[3][0] != 0, "There is one partition"
    config = c.a.config.read_text()
    c.a.config.write_text(config.replace("<partitions>1</partitions>", "<partitions>4</partitions>"))
    c.a.query("SYSTEM RELOAD CONFIG")
    eventually(lambda: Client(c.a.host).produce({3: encode_batch(values("y", 1))})[3][0] == 0, "the new number of partitions")
    # Nothing changed, so connections must survive.
    client = Client(c.a.host)
    put(client, values("a", 1))
    c.a.query("SYSTEM RELOAD CONFIG")
    put(client, values("b", 1))


@test(endpoint="<max_connections>5</max_connections>")
def connections_are_limited(c):
    clients = [Client(c.a.host) for _ in range(5)]
    for client in clients:
        put(client, values("x", 1))
    extra = Client(c.a.host)
    try:
        extra.produce({0: encode_batch(values("y", 1))})
        raise AssertionError("The sixth connection was accepted")
    except (OSError, RuntimeError, EOFError):
        pass
    assert c.a.query("SELECT 1") == "1"
    clients.pop().close()
    eventually(lambda: put(Client(c.a.host), values("z", 1)), "a free place")


@test()
def stops_quickly_with_waiting_consumers(c):
    """`check.py` also looks for errors in the log."""
    import threading
    a = Client(c.a.host)
    offset = put(a, values("x", 1))[0][0]
    assert a.read(offset, 1)
    waiting = Client(c.a.host)

    def wait():
        try:
            waiting.fetch(offset + 1, wait_ms=25000)
        except (OSError, RuntimeError, EOFError):
            pass
    thread = threading.Thread(target=wait)
    thread.start()
    time.sleep(0.5)
    start = time.monotonic()
    c.a.stop()
    assert time.monotonic() - start < 15, "The server waited for an idle consumer"
    thread.join()


# --- found by the second review ---

@test(replicas=3, session_timeout_ms=3000)
def withdrawn_batch_does_not_block_its_producer(c):
    """The only replica that has a batch dies before the quorum. No later batch may be stored before the producer has repeated this one."""
    a, b = Client(c.a.host), Client(c.b.host)
    p = Idempotent(a)
    assert p.send(a, 0, values("first", 1), acks=-1)[0] == 0
    for replica in c.replicas[1:]:
        replica.query("SYSTEM STOP FETCHES kafka_log")
    assert p.send(a, 1, values("withdrawn", 1), acks=-1, timeout_ms=1000)[0] == FEW_REPLICAS_AFTER_APPEND
    c.a.stop(kill=True)
    assert p.send(b, 1, values("withdrawn", 1), acks=-1, timeout_ms=1000)[0] == FEW_REPLICAS_AFTER_APPEND
    early = p.send(b, 2, values("next", 1), acks=-1, timeout_ms=1000)
    for replica in c.replicas[1:]:
        replica.query("SYSTEM START FETCHES kafka_log")
    again = eventually(lambda: (lambda r: r if r[0] not in (FEW_REPLICAS, FEW_REPLICAS_AFTER_APPEND, STORAGE_ERROR) else None)(
        p.send(b, 1, values("withdrawn", 1), acks=-1, timeout_ms=2000)), "an answer for the withdrawn batch", 60)
    assert again[0] == 0, f"The producer is stuck: {again}, the next batch got {early}"
    assert early[0] in (FEW_REPLICAS, FEW_REPLICAS_AFTER_APPEND), f"A batch was stored after one that could be withdrawn: {early}"
    following = p.send(b, 2, values("next", 1), acks=-1)
    assert following[0] == 0 and following[1] > again[1]


@test(connect_to=[2, 1], delay_keeper=True, session_timeout_ms=30000)
def late_commit_does_not_lose_the_batch(c):
    """The connection breaks, and Keeper gets the commit only after the writer has looked for it and started again."""
    from concurrent.futures import ThreadPoolExecutor
    a, b = Client(c.a.host, timeout=60), Client(c.b.host)
    p = Idempotent(a)
    assert p.send(a, 0, values("first", 1))[0] == 0
    pause = "FAILPOINT rmt_commit_part_pause_before_multi"
    c.a.query(f"SYSTEM ENABLE {pause}")
    with ThreadPoolExecutor(1) as pool:
        sending = pool.submit(p.send, a, 1, values("late", 1), timeout_ms=60000)
        c.a.query(f"SYSTEM WAIT {pause} PAUSE")
        c.delay.hold()
        c.a.query(f"SYSTEM NOTIFY {pause}")
        eventually(lambda: any(b"/kafka_producers/" in data for _, data in c.delay.held), "the commit request")
        c.a.query(f"SYSTEM ENABLE {pause}")  # It works once.
        c.delay.disconnect()
        try:
            c.a.query(f"SYSTEM WAIT {pause} PAUSE", timeout=20)
            is_repeated = True
        except TimeoutError:
            is_repeated = False
        c.delay.deliver()
        time.sleep(1)
        c.a.query(f"SYSTEM DISABLE {pause}")
        error, offset = sending.result()
    assert is_repeated, "The writer did not start again"
    if error:
        error, offset = eventually(lambda: (lambda r: r if r[0] == 0 else None)(p.send(a, 1, values("late", 1))), "an answer", 30)
    c.sync()
    assert c.a.query("SELECT count() FROM kafka_log WHERE value = 'late0'") == "1", f"Acknowledged at {offset}, but it is not stored"
    assert b.read(offset, 1) == [(offset, b"late0")]


@test(buckets=4, partitions=8)
def dropped_partition_does_not_disturb_the_others(c):
    a = Client(c.a.host)
    logs = {p: put(a, values(f"p{p}-", 3), p) for p in range(8)}
    ids = {p: c.a.query(f"SELECT DISTINCT _partition_id FROM kafka_log WHERE partition_id = {p}") for p in range(8)}
    dropped = 0
    kept = next(p for p in range(8) if ids[p] != ids[dropped])
    clients = [Client(r.host) for r in c.replicas]
    for client in clients:
        assert client.read(logs[dropped][0][0], 3, dropped) == logs[dropped]
        assert client.read(logs[kept][0][0], 3, kept) == logs[kept]
    resets = [r.query("SELECT sum(value) FROM system.events WHERE event = 'KafkaProtocolFollowerResets'") for r in c.replicas]
    c.a.query(f"ALTER TABLE kafka_log DROP PARTITION ID '{ids[dropped]}'")
    c.sync()
    for client in clients:
        eventually(lambda: client.fetch(logs[dropped][0][0], dropped)[0] == OUT_OF_RANGE, "the end of the dropped records")
        assert client.fetch(logs[kept][0][0], kept)[0] == 0
    new = put(a, values("new", 2), dropped)
    assert new[0][0] > logs[dropped][-1][0], "An offset was used again"
    for client in clients:
        assert client.read(new[0][0], 2, dropped) == new
        assert eventually(lambda: client.offsets(dropped, timestamp=-2), "offsets") == (0, new[0][0])
    more = put(a, values("more", 1), kept)
    assert clients[1].read(more[0][0], 1, kept) == more
    assert resets == [r.query("SELECT sum(value) FROM system.events WHERE event = 'KafkaProtocolFollowerResets'") for r in c.replicas]


@test()
def oldest_part_can_be_dropped(c):
    """Like after a `TTL`. The rest of the log stays readable, and the earliest offset moves."""
    a, b = Client(c.a.host), Client(c.b.host)
    logs = [put(a, values(f"{i}-", 2)) for i in range(4)]
    c.sync()
    for client in (a, b):
        assert client.offsets(timestamp=-2) == (0, logs[0][0][0])
    for r in c.replicas:
        r.query("SYSTEM STOP MERGES kafka_log")
    part = c.a.query("SELECT name FROM system.parts WHERE active AND table = 'kafka_log' ORDER BY min_block_number LIMIT 1")
    c.a.query(f"ALTER TABLE kafka_log DROP PART '{part}'")
    c.sync()
    first = int(c.a.query(f"SELECT min({BLOCK}) * {1 << 20} FROM kafka_log"))
    assert first > logs[0][0][0], "Nothing was dropped"
    for client in (a, b):
        eventually(lambda: client.offsets(timestamp=-2) == (0, first), "the new earliest offset")
        assert client.fetch(logs[0][0][0])[0] == OUT_OF_RANGE
        rest = [x for log in logs for x in log if x[0] >= first]
        assert client.read(first, len(rest)) == rest


@test()
def changed_column_type_is_an_error(c):
    a, b = Client(c.a.host), Client(c.b.host)
    log = put(a, values("x", 2))
    assert b.read(log[0][0], 2) == log
    c.a.query("ALTER TABLE kafka_log MODIFY COLUMN key String DEFAULT ''", alter_sync=2, mutations_sync=2)
    error, _ = a.produce({0: encode_batch(values("y", 1))})[0]
    assert error == STORAGE_ERROR
    c.a.query("ALTER TABLE kafka_log MODIFY COLUMN key Nullable(String)", alter_sync=2, mutations_sync=2)
    more = eventually(lambda: [x for x in [a.produce({0: encode_batch(values("z", 1))})[0]] if x[0] == 0], "writes after the type is restored")
    assert b.read(more[0][1], 1) == [(more[0][1], b"z0")]


@test(profile="<max_rows_to_read>60</max_rows_to_read><read_overflow_mode>break</read_overflow_mode><limit>7</limit><max_result_rows>5</max_result_rows>"
              "<insert_deduplication_token>same</insert_deduplication_token>")
def profile_limits_do_not_hide_records(c):
    """The profile of the server applies to what the endpoint reads and writes."""
    a, b = Client(c.a.host), Client(c.b.host)
    everything = [x for i in range(4) for x in put(a, values(f"{i}-", 50))]
    assert b.read(everything[0][0], 200) == everything, "The buffer"
    c.b.restart()
    b = Client(c.b.host)
    assert eventually(lambda: b.read(everything[0][0], 200), "the history") == everything
    assert b.offsets(timestamp=-2) == (0, everything[0][0])


@test(endpoint="<producer_expiration_seconds>4</producer_expiration_seconds>")
def idle_producers_are_forgotten(c):
    a = Client(c.a.host)
    idle, active = Idempotent(a), Idempotent(a)
    assert idle.send(a, 0, values("i", 1))[0] == 0
    count = lambda: int(c.a.query("SELECT count() FROM system.zookeeper WHERE path = '/kafka_log/kafka_producers'"))
    sequence, deadline = 0, time.monotonic() + 30
    while sequence < 8 or count() != 1:
        assert time.monotonic() < deadline, f"{count()} producers are left"
        assert active.send(a, sequence, values("a", 1))[0] == 0
        sequence += 1
        time.sleep(0.5)
    assert idle.send(a, 1, values("i", 1))[0] == UNKNOWN_PRODUCER
    assert active.send(a, sequence, values("a", 1))[0] == 0


@test(partitions=2)
def consumer_of_an_empty_partition_is_at_the_end(c):
    """Block numbers grow with the records of other partitions. Clients compare their position with the high watermark."""
    a, b = Client(c.a.host), Client(c.b.host)
    positions = []
    for i in range(3):
        put(a, values(i, 2), 1)
        c.sync()
        positions.append(eventually(lambda: [x for x in [b.offsets(0)] if x[0] == 0], "offsets")[0][1])
        for position in positions:
            assert b.fetch(position, 0)[:2] == (0, position), "Not at the end"
    first = put(a, values("first", 1), 0)
    for position in positions:
        assert b.read(position, 1, 0) == first


@test()
def read_only_replica_does_not_keep_its_producers(c):
    clients = [Client(r.host) for r in c.replicas]
    assert [x.leader() for x in clients] == [1, 2]
    for keeper in c.keepers:
        keeper.stop(kill=True)
    eventually(lambda: [x.leader() for x in clients] == [2, 1], "read-only replicas", timeout=60)
    for keeper in c.keepers:
        keeper.start(wait=False)
    eventually(lambda: [x.leader() for x in clients] == [1, 2], "writable replicas", timeout=60)
    put(clients[0], values("x", 1))


@test(partitions=2)
def expired_records_are_out_of_range(c):
    """A `TTL` puts an empty part in the place of the removed ones, so no blocks are missing."""
    clients = [Client(r.host) for r in c.replicas]
    for client in clients:
        client.leader()  # A server follows the table from the first request on.
    old = put(clients[0], values("old", 3), timestamp=int(time.time() * 1000) - 3600_000)
    quiet = put(clients[0], values("quiet", 1), 1, timestamp=int(time.time() * 1000) - 3600_000)
    new = put(clients[0], values("new", 2))
    c.sync()
    for client in clients:
        # 0 also means the beginning, until this replica has seen the first block.
        result = eventually(lambda: (r := client.offsets(timestamp=-2))[0] == 0 and r, "the server to know its position")
        earliest = result[1]
        assert earliest in (0, old[0][0]), (earliest, old[0][0])
        assert client.read(earliest, 5) == old + new
        assert client.read(quiet[0][0], 1, 1) == quiet
        assert client.read(old[0][0], 5) == old + new
    c.a.query("ALTER TABLE kafka_log MODIFY SETTING ttl_only_drop_parts = 1, merge_with_ttl_timeout = 0")
    c.a.query("ALTER TABLE kafka_log MODIFY TTL toDateTime(intDiv(timestamp_ms, 1000)) + INTERVAL 10 MINUTE", mutations_sync=2)
    for r in c.replicas:
        eventually(lambda: r.query("SELECT count() FROM kafka_log") == "2", "the records to expire", timeout=60)
    for client in clients:
        assert eventually(lambda: client.offsets(timestamp=-2) == (0, new[0][0]), "the new earliest offset")
        assert client.fetch(old[0][0])[0] == OUT_OF_RANGE, "A consumer skips the removed records without noticing"
        assert client.read(new[0][0], 2) == new
        assert client.fetch(quiet[0][0] + 1, 1)[0] == 0, "This consumer has read everything"
    last = put(clients[0], values("last", 1), 1)
    for client in clients:
        assert client.read(quiet[0][0] + 1, 1, 1) == last


# --- found by the third review ---

@test(partitions=2)
def consumer_at_the_end_survives_a_truncate(c):
    """It has read everything, so the new records are the next ones for it. `OFFSET_OUT_OF_RANGE` would make it jump over them."""
    clients = [Client(r.host) for r in c.replicas]
    old = put(clients[0], values("old", 5))
    for client in clients:
        assert client.read(old[0][0], 5) == old
        assert client.fetch(old[-1][0] + 1)[0] == 0
    end = eventually(lambda: [x for x in [clients[0].offsets()] if x[0] == 0], "offsets")[0][1]
    c.a.query("TRUNCATE TABLE kafka_log", alter_sync=2)
    for client in clients:
        eventually(lambda: client.fetch(old[0][0])[0] == OUT_OF_RANGE, "the end of the old records")
        eventually(lambda: client.offsets()[1] > end, "the new position")
    positions = {old[-1][0] + 1, end, clients[0].offsets()[1]}
    seen = []

    def poll():
        seen.extend((i, p, client.fetch(p, wait_ms=1)[0]) for i, client in enumerate(clients) for p in positions)

    for _ in range(5):
        poll()
    new = put(clients[0], values("new", 2))
    for _ in range(20):
        poll()
    assert not [x for x in seen if x[2] == OUT_OF_RANGE], seen
    for client in clients:
        for position in positions:
            assert client.read(position, 2) == new


@test(partitions=3, table_settings=", old_parts_lifetime = 1")
def removed_records_do_not_disturb_who_has_read_them(c):
    """Also not a partition without records, and not after a restart, when the bounds come from the table."""
    for r in c.replicas:
        r.query("SYSTEM STOP MERGES kafka_log")
    a = Client(c.a.host)
    quiet = put(a, values("quiet", 1), 1)
    log = [put(a, values(f"{i}-", 2)) for i in range(4)]
    c.sync()
    c.b.restart()
    c.b.query("SYSTEM STOP MERGES kafka_log")
    clients = [Client(r.host) for r in c.replicas]
    empty = {}
    for client in clients:
        assert eventually(lambda: client.offsets(1, timestamp=-2), "offsets") == (0, quiet[0][0])
        empty[client] = client.offsets(2)[1]
    for i in range(3):
        part = c.a.query("SELECT name FROM system.parts WHERE active AND table = 'kafka_log' ORDER BY min_block_number LIMIT 1")
        c.a.query(f"ALTER TABLE kafka_log DROP PART '{part}'", alter_sync=2)
        for client in clients:
            eventually(lambda: client.offsets(timestamp=-2) == (0, log[i][0][0]), "the new earliest offset")
            assert client.fetch(quiet[0][0], 1)[0] == OUT_OF_RANGE
            assert client.fetch(quiet[0][0] + 1, 1)[0] == 0, f"Dropped {i + 1} parts"
            assert client.fetch(empty[client], 2)[0] == 0, f"Dropped {i + 1} parts"
    last = [put(a, values("last", 1), p) for p in (1, 2)]
    for client in clients:
        assert client.read(quiet[0][0] + 1, 1, 1) == last[0]
        assert client.read(empty[client], 1, 2) == last[1]


@test()
def removed_middle_part_is_reported(c):
    """Consumers go on after it, but the operator can see that they skipped something."""
    c.a.query("SYSTEM STOP MERGES kafka_log")
    c.b.query("SYSTEM STOP MERGES kafka_log")
    log = [put(Client(c.a.host), values(f"{i}-", 2)) for i in range(4)]
    c.sync()
    c.b.restart()  # So that the records are not in the buffer.
    c.b.query("SYSTEM STOP MERGES kafka_log")
    client = Client(c.b.host)
    assert eventually(lambda: client.offsets(timestamp=-2), "offsets") == (0, log[0][0][0])
    part = c.a.query("SELECT name FROM system.parts WHERE active AND table = 'kafka_log' ORDER BY min_block_number LIMIT 1 OFFSET 1")
    c.a.query(f"ALTER TABLE kafka_log DROP PART '{part}'", alter_sync=2)
    assert client.read(log[0][0][0], 6) == log[0] + log[2] + log[3]
    assert c.b.query("SELECT sum(value) FROM system.events WHERE event = 'KafkaProtocolRemovedRanges'") == "1"


@test(replicas=3, session_timeout_ms=3000)
def withdrawn_batch_does_not_stop_consumers(c):
    """One replica gives up the batch. The other one, which only learns that, must not wait for it either."""
    others = c.replicas[1:]
    a = Client(c.a.host)
    first = put(a, values("first", 1))
    c.sync()
    for replica in others:
        replica.query("SYSTEM STOP MERGES kafka_log")
        replica.query("SYSTEM STOP FETCHES kafka_log")
    assert a.produce({0: encode_batch(values("withdrawn", 1))}, acks=-1, timeout_ms=1000)[0][0] == FEW_REPLICAS_AFTER_APPEND
    c.a.stop(kill=True)
    for replica in others:
        replica.query("SYSTEM START FETCHES kafka_log")
    b = Client(c.b.host)
    later = eventually(lambda: [x for x in [b.produce({0: encode_batch(values("later", 1))})[0]] if x[0] == 0], "a write", 60)[0][1]
    for replica in others:
        assert Client(replica.host).read(first[0][0], 2, timeout=60) == first + [(later, b"later0")], replica.name


@test(replicas=3)
def new_replica_completes_a_pending_quorum(c):
    """The replica that waited for the part is replaced. The copy of the new one counts, or consumers would wait forever."""
    for replica in c.replicas[1:]:
        replica.query("SYSTEM STOP FETCHES kafka_log")
    a = Client(c.a.host)
    assert a.produce({0: encode_batch(values("x", 1))}, acks=-1, timeout_ms=1000)[0][0] == FEW_REPLICAS_AFTER_APPEND
    for r in c.replicas[1:]:
        r.query("DROP TABLE kafka_log SYNC")
    c.create(replicas=[c.b])
    base = int(c.a.query(f"SELECT min({BLOCK}) * {1 << 20} FROM kafka_log"))
    for r in (c.a, c.b):
        assert Client(r.host).read(base, 1, timeout=60) == [(base, b"x0")]


@test()
def truncate_forgets_a_pending_quorum(c):
    a = Client(c.a.host)
    p = Idempotent(a)
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    assert p.send(a, 0, values("x", 1), acks=-1, timeout_ms=1000)[0] == FEW_REPLICAS_AFTER_APPEND
    c.a.query("TRUNCATE TABLE kafka_log")
    c.b.query("SYSTEM START FETCHES kafka_log")
    # It was never confirmed, so the producer sends it again.
    log = [(eventually(lambda: [x for x in [p.send(a, i, values(v, 1), acks=-1)] if x[0] == 0], v, 30)[0][1], f"{v}0".encode())
           for i, v in enumerate("xy")]
    for r in c.replicas:
        assert Client(r.host).read(log[0][0], 2) == log


# --- found by the fourth review ---

@test(table_settings=", old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 1")
def refetched_part_keeps_its_records(c):
    """The only part of a bucket is found broken and fetched again. Nothing was removed, so no offset may become out of range.

    The part is not fetched before its outdated copy is gone, so this must not take long.
    """
    a, b = Client(c.a.host), Client(c.b.host)
    log = put(a, values("x", 5))
    c.sync()
    assert b.read(log[0][0], 5) == log
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    path = c.b.query("SELECT path FROM system.parts WHERE active AND table = 'kafka_log'")
    for file in glob.glob(f"{path}/*.bin"):
        os.truncate(file, 1)
    c.b.query("CHECK TABLE kafka_log")
    eventually(lambda: c.b.query("SELECT count() FROM system.parts WHERE active AND table = 'kafka_log'") == "0", "the broken part to go")
    seen = set()
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        seen.add(b.fetch(log[0][0], wait_ms=1)[0])
        seen.add(("earliest", b.offsets(timestamp=-2)))
        time.sleep(0.05)
    c.b.query("SYSTEM START FETCHES kafka_log")
    assert b.read(log[0][0], 5, timeout=60) == log
    assert eventually(lambda: b.offsets(timestamp=-2) == (0, log[0][0]), "the earliest offset")
    assert OUT_OF_RANGE not in seen, seen
    assert not [x for x in seen if isinstance(x, tuple) and x[1][0] == 0 and x[1][1] > log[0][0]], seen


@test()
def deleted_records_do_not_stop_consumers(c):
    """A lightweight `DELETE` hides all rows of the first part, but the part still has them."""
    a, b = Client(c.a.host), Client(c.b.host)
    old = [x for i in range(3) for x in put(a, values(f"{i}-", 2))]
    c.a.query("OPTIMIZE TABLE kafka_log FINAL", alter_sync=2)
    for r in c.replicas:
        r.query("SYSTEM STOP MERGES kafka_log")
    new = put(a, values("new", 2))
    c.sync()
    for r in c.replicas:
        r.query("SYSTEM START MERGES kafka_log")
    c.a.query("DELETE FROM kafka_log WHERE value LIKE '%-%'", lightweight_deletes_sync=2)
    for client in (a, b):
        eventually(lambda: client.offsets(timestamp=-2) == (0, new[0][0]), "the new earliest offset")
        assert client.fetch(old[0][0])[0] == OUT_OF_RANGE
        assert client.read(new[0][0], 2) == new


@test(partitions=2)
def newest_part_can_be_dropped(c):
    """Nothing comes after the hole, but all records before it stay readable. The server restarts, so they are not in the buffer."""
    for r in c.replicas:
        r.query("SYSTEM STOP MERGES kafka_log")
    a = Client(c.a.host)
    log = [put(a, values(f"{i}-", 2)) for i in range(3)]
    c.sync()
    c.b.restart()
    c.b.query("SYSTEM STOP MERGES kafka_log")
    b = Client(c.b.host)
    eventually(lambda: b.offsets(1)[0] == 0, "the replica to be ready")
    part = c.a.query("SELECT name FROM system.parts WHERE active AND table = 'kafka_log' ORDER BY min_block_number DESC LIMIT 1")
    c.a.query(f"ALTER TABLE kafka_log DROP PART '{part}'", alter_sync=2)
    assert b.read(log[0][0][0], 4) == log[0] + log[1]
    assert eventually(lambda: b.offsets(timestamp=-2) == (0, log[0][0][0]), "the earliest offset")
    assert b.fetch(log[1][-1][0] + 1)[0] == 0
    new = put(a, values("new", 1))
    assert b.read(log[1][-1][0] + 1, 1) == new


# --- one partition per day ---

@test()
def offsets_continue_on_the_next_day(c):
    """Block numbers start again, offsets do not. A replica whose clock is behind writes to the new day too."""
    a, b = Client(c.a.host), Client(c.b.host)
    log = put(a, values("today", 3)) + put(b, values("today-b", 2))
    assert b.read(log[0][0], 5) == log
    today = log[0][0] >> 47
    assert c.start_day(1) == today + 1
    log += put(a, values("tomorrow", 2)) + put(b, values("tomorrow-b", 2)) + put(a, values("last", 1))
    assert log == sorted(log) and [x[0] >> 47 for x in log] == [today] * 5 + [today + 1] * 5
    for client in (a, b):
        assert client.read(log[0][0], 10) == log
        assert client.read(log[4][0] + 1, 5) == log[5:]
        assert eventually(lambda: client.offsets(timestamp=-2) == (0, log[0][0]), "the earliest offset")
        assert client.offsets() == (0, log[-1][0] + 1)
    c.sync()
    for r in c.replicas:
        assert r.query(f"SELECT groupArray(o) = {[x[0] for x in log]} FROM (SELECT {OFFSET} AS o FROM kafka_log ORDER BY o)") == "1"
        assert r.query("SELECT countDistinct(_partition_id) FROM kafka_log WHERE toDate(inserted_at) >= toDate(now('UTC'))") == "2"
        r.restart()
    for r in c.replicas:  # Now from the table.
        assert Client(r.host).read(log[0][0], 10, timeout=60) == log


@test(connect_to=[2, 1], delay_keeper=True, session_timeout_ms=30000)
def late_commit_does_not_go_to_the_previous_day(c):
    """An insert is on its way to Keeper when the next day begins. Consumers have already gone on, so it must not appear behind them."""
    a, b = Client(c.a.host), Client(c.b.host)
    first = put(b, values("first", 1))
    put(a, values("warm", 1))
    c.delay.hold()
    import threading
    late = []
    thread = threading.Thread(target=lambda: late.append(put(Client(c.a.host), values("late", 1))))
    thread.start()
    time.sleep(1)
    c.start_day(1)
    # A new block can only be seen once it is certain what becomes of the earlier ones.
    new = put(b, values("new", 1))
    c.delay.deliver()
    thread.join(60)
    assert late, "The late insert has failed"
    assert late[0][0][0] >> 47 == new[0][0] >> 47 == (first[0][0] >> 47) + 1, (first, late, new)
    expected = sorted(late[0] + new)
    for r in c.replicas:
        assert [x for x in Client(r.host).read(first[0][0], 4) if x[0] >> 47 > first[0][0] >> 47] == expected


@test(buckets=4, partitions=8)
def old_day_can_be_dropped(c):
    """The way to remove old records. Only consumers that still need them notice."""
    a = Client(c.a.host)
    logs = {p: put(a, values(f"old{p}-", 2), p) for p in range(8)}
    clients = [Client(r.host) for r in c.replicas]
    for client in clients:
        for p in range(8):
            assert client.read(logs[p][0][0], 2, p) == logs[p]
            assert client.fetch(logs[p][1][0] + 1, p)[0] == 0  # Consumers poll at the end, and the replica remembers it.
    c.start_day(1)
    new = {p: put(a, values(f"new{p}-", 2), p) for p in range(4)}
    for client in clients:
        for p in range(4):
            assert client.read(logs[p][1][0] + 1, 2, p) == new[p]
    for partition in c.a.query(f"SELECT DISTINCT _partition_id FROM kafka_log WHERE toDate(inserted_at) = toDate({logs[0][0][0] >> 47})").split():
        c.a.query(f"ALTER TABLE kafka_log DROP PARTITION ID '{partition}'", alter_sync=2)
    for client in clients:
        for p in range(4):
            earliest = eventually(lambda: (lambda r: r[0] == 0 and r[1] > logs[p][1][0] and r[1])(client.offsets(p, timestamp=-2)), "the new earliest offset")
            assert earliest <= new[p][0][0] and client.read(earliest, 2, p) == new[p]
            assert client.fetch(logs[p][0][0], p)[0] == OUT_OF_RANGE
        for p in range(8):
            error = client.fetch(logs[p][1][0] + 1, p)[0]
            assert error == 0, f"This consumer has read everything: partition {p}, error {error}"
    last = {p: put(a, values("last", 1), p) for p in range(8)}
    for client in clients:
        for p in range(8):
            assert client.read(logs[p][1][0] + 1, 3 if p < 4 else 1, p) == (new[p] if p < 4 else []) + last[p]


@test()
def lagging_replica_does_not_skip_the_end_of_a_day(c):
    """It gets the first part of the new day before the last one of the previous day."""
    a, b = Client(c.a.host), Client(c.b.host)
    for r in c.replicas:
        r.query("SYSTEM STOP MERGES kafka_log")
    log = put(a, values("first", 1))
    assert b.read(log[0][0], 1) == log
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    log += put(a, values("end", 2))
    c.start_day(1)
    new = put(b, values("new", 1))  # The part is on this replica at once.
    for _ in range(10):
        error, _, _, found = b.fetch(log[1][0], wait_ms=100)
        assert error == 0 and not found, (error, found)
    c.b.query("SYSTEM START FETCHES kafka_log")
    assert b.read(log[0][0], 4) == a.read(log[0][0], 4) == log + new


@test()
def repeated_batch_is_recognized_on_the_next_day(c):
    a, b = Client(c.a.host), Client(c.b.host)
    p = Idempotent(a)
    first = p.send(a, 0, values("x", 2))
    assert first[0] == 0
    c.start_day(1)
    assert p.send(b, 0, values("x", 2)) == first
    second = p.send(b, 2, values("y", 1))
    assert second[0] == 0 and second[1] >> 47 == (first[1] >> 47) + 1
    assert c.b.query("SELECT count() FROM kafka_log") in ("1", "3")


@test(partitions=2)
def start_of_an_empty_partition_stays_valid(c):
    """Offset 0 was never removed, so a consumer that waits there must not be sent elsewhere, or it could miss the first records."""
    clients = [Client(r.host) for r in c.replicas]
    for client in clients:
        for p in range(2):
            assert client.offsets(p) == client.offsets(p, timestamp=-2) == (0, 0)
    log = put(clients[0], values("first", 2))
    c.sync()
    for restarted in (False, True):
        for r in c.replicas:
            if restarted:
                r.restart()
            client = Client(r.host)
            eventually(lambda: client.offsets()[0] == 0, "the replica")
            assert client.fetch(0, 1)[0] == 0
            assert client.read(0, 2) == log
    # Now there is something that such a consumer misses.
    c.start_day(1)
    put(Client(c.a.host), values("second", 1))
    c.a.query(f"ALTER TABLE kafka_log DROP PARTITION ID '{c.a.query('SELECT min(_partition_id) FROM kafka_log')}'", alter_sync=2)
    for forget in (False, True):
        if forget:
            c.a.query("ALTER TABLE kafka_log FORGET PARTITION ID '" + c.a.query(
                "SELECT min(name) FROM system.zookeeper WHERE path = '/kafka_log/block_numbers'") + "'")
        for r in c.replicas:
            r.restart()
            client = Client(r.host)
            eventually(lambda: client.offsets()[0] == 0, "the replica")
            assert client.fetch(0)[0] == OUT_OF_RANGE


# --- several requests in flight on one connection ---

def send_all(client, requests):
    """Sends all (key, version, body) at once. Returns the bodies of the responses."""
    client.socket.sendall(b"".join(client.frame(*request, i) for i, request in enumerate(requests)))
    responses = []
    for i in range(len(requests)):
        number, body = client.response()
        assert number == i, f"Response {number} instead of {i}"
        responses.append(body)
    return responses


@test(partitions=2)
def requests_in_flight_share_inserts(c):
    """More than the limit of one connection. The order is kept, and the inserts are much fewer than the requests."""
    client, count = Client(c.a.host), 250
    batches = [encode_batch([b"%d" % i]) for i in range(count)]
    answers = [client.produced(body, 1) for body in send_all(client, [(0, 3, client.produce_body({i % 2: b})) for i, b in enumerate(batches)])]
    for p in range(2):
        log = [(answers[i][p][1], b"%d" % i) for i in range(p, count, 2)]
        assert all(answers[i][p][0] == 0 for i in range(p, count, 2)) and log == sorted(log)
        assert Client(c.b.host).read(log[0][0], len(log), p) == log
    inserts = int(c.a.query("SELECT uniqExact(batch_id) FROM kafka_log"))
    assert inserts <= count / 10, f"{inserts} inserts"


@test()
def answers_stay_in_order(c):
    """Requests with an error, without an answer, and of other kinds do not overtake those that wait for their insert."""
    client = Client(c.a.host)
    p = Idempotent(client)
    client.read(put(client, values("before", 1))[0][0], 1)
    def batch(sequence, name):
        return client.produce_body({0: encode_batch([name], p.id, p.epoch, sequence)})
    offsets = struct.pack(">iih", -1, 1, 6) + b"orders" + struct.pack(">iiq", 1, 0, -1)
    first, gap, second, bad, latest, third, repeated = send_all(client, [
        (0, 3, batch(0, b"first")), (0, 3, batch(7, b"gap")), (0, 3, batch(1, b"second")),
        (0, 3, client.produce_body({5: encode_batch([b"no such partition"])})), (2, 1, offsets), (0, 3, batch(2, b"third")), (0, 3, batch(1, b"second"))])
    first, gap, second, bad, third, repeated = [client.produced(x, 1) for x in (first, gap, second, bad, third, repeated)]
    assert [x[0][0] for x in (first, gap, second, third)] == [0, 45, 0, 0] and bad[5][0] == 3
    assert repeated[0] == second[0], (repeated, second)
    assert struct.unpack_from(">hqq", latest, 4 + 2 + 6 + 4 + 4)[0] == 0
    log = [(first[0][1], b"first"), (second[0][1], b"second"), (third[0][1], b"third")]
    assert client.read(log[0][0], 3) == log


@test()
def requests_without_acknowledgement_are_stored(c):
    client = Client(c.a.host)
    first = put(client, values("first", 1))
    client.socket.sendall(b"".join(client.frame(0, 3, client.produce_body({0: encode_batch([b"%d" % i])}, acks=0)) for i in range(150)))
    last = put(client, values("last", 1))  # Its response is the first one.
    found = client.read(first[0][0], 152)
    assert found[0] == first[0] and found[-1] == last[0] and [v for _, v in found[1:-1]] == [b"%d" % i for i in range(150)]
    # Also if the producer leaves at once.
    client.socket.sendall(b"".join(client.frame(0, 3, client.produce_body({0: encode_batch([b"%d" % i])}, acks=0)) for i in range(20)))
    client.close()
    assert [v for _, v in Client(c.b.host).read(last[0][0] + 1, 20)] == [b"%d" % i for i in range(20)]


@test(partitions=3)
def topics_can_be_repeated_in_a_request(c):
    """The Java consumer groups only neighbors by topic, so it can ask for orders, payments, orders, payments..."""
    client = Client(c.a.host)
    wanted = [(topic, p) for p in range(3) for topic in ("orders", "payments")]
    logs = {}
    for topic, p in wanted:
        error, base = client.produce({p: encode_batch([f"{topic}{p}".encode()])}, topic)[p]
        assert error == 0
        logs[topic, p] = base
        assert client.read(base, 1, p, topic=topic) == [(base, f"{topic}{p}".encode())]
    fetch = struct.pack(">iiiibi", -1, 1000, 1, 1 << 20, 0, len(wanted)) + b"".join(
        struct.pack(">h", len(topic)) + topic.encode() + struct.pack(">iiqqi", 1, p, logs[topic, p], -1, 1 << 20) for topic, p in wanted)
    offsets = struct.pack(">ii", -1, len(wanted)) + b"".join(
        struct.pack(">h", len(topic)) + topic.encode() + struct.pack(">iiq", 1, p, -1) for topic, p in wanted)
    found = client.request(1, 6, fetch)
    assert struct.unpack_from(">ii", found)[1] == len(wanted) and all(f"{topic}{p}".encode() in found for topic, p in wanted)
    assert struct.unpack_from(">i", client.request(2, 1, offsets))[0] == len(wanted)


@test()
def latest_offset_covers_confirmed_records(c):
    """A client that reads up to the end must not miss a record that another server has confirmed."""
    a, b = Client(c.a.host), Client(c.b.host)
    first = a.produce({0: encode_batch([b"x"])}, acks=1)[0][1]
    eventually(lambda: b.offsets() == (0, first + 1), "the first record")
    for i in range(20):
        error, base = a.produce({0: encode_batch([b"x"])}, acks=1)[0]
        assert error == 0
        error, end = b.offsets()
        assert (error, end) == (0, base + 1), (i, error, end, base)
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    error, base = a.produce({0: encode_batch([b"y"])}, acks=1)[0]
    assert error == 0
    error, end = b.offsets()
    assert error != 0, f"The end is {end}, but {base} is confirmed"
    c.b.query("SYSTEM START FETCHES kafka_log")
    eventually(lambda: b.offsets() == (0, base + 1), "the end")


@test(replicas=1, server_config="<memory_worker_use_cgroup>0</memory_worker_use_cgroup>")
def requests_respect_the_memory_limit(c):
    """Requests of 8 MiB must not take the server far over its limit, or the operating system kills it."""
    # Without `memory_worker_use_cgroup` it would also count the servers of other tests.
    used = max(int(c.a.query("SELECT value FROM system.metrics WHERE metric = 'MemoryTracking'")), c.a.rss_mb() << 20)
    text = c.a.config.read_text()
    def limit(value):
        c.a.config.write_text(text.replace("</macros>", f"</macros><max_server_memory_usage>{value}</max_server_memory_usage>"))
        c.a.query("SYSTEM RELOAD CONFIG")
    limit(used + (150 << 20))
    size, waiting = 8 << 20, []
    for _ in range(40):
        s = socket.create_connection((c.a.host, KAFKA))
        s.sendall(struct.pack(">ihhi", size, 0, 3, 1))
        waiting.append(s)
    def refused():
        count = 0
        for s in waiting:
            s.setblocking(False)
            try:
                count += s.recv(1) == b""
            except BlockingIOError:
                pass
            except ConnectionError:
                count += 1
        return count
    eventually(lambda: refused() >= 10, "refused requests", timeout=10)
    assert refused() < 40, "Nothing fits below the limit"
    for s in waiting:
        s.close()
    client = Client(c.a.host)
    assert eventually(lambda: client.produce({0: encode_batch([b"x"])})[0][0] == 0, "the memory to be free again")


# --- older records of many partitions, read together ---

def follow(client, logs, starts, max_bytes, timeout=60):
    """Reads all partitions with common requests until everything is there. `starts`: {partition: index in its log}."""
    offsets = {p: log[starts.get(p, 0)][0] if starts.get(p, 0) < len(log) else log[-1][0] + 1 for p, log in logs.items()}
    found = {p: [] for p in logs}
    deadline = time.monotonic() + timeout
    while any(len(found[p]) < len(logs[p]) - starts.get(p, 0) for p in logs):
        assert time.monotonic() < deadline, {p: (len(found[p]), len(logs[p]) - starts.get(p, 0)) for p in logs}
        for p, (error, _, _, records) in client.fetch_many(offsets, wait_ms=100, max_bytes=max_bytes).items():
            assert error in (0, STORAGE_ERROR), (p, error)
            if records:
                found[p] += records
                offsets[p] = records[-1][0] + 1
    return found


@test(buckets=4, partitions=40)
def many_partitions_are_read_together(c):
    """Partitions of very different sizes, over several buckets, blocks and days. Nobody may lose, repeat or get foreign records."""
    import random
    rng = random.Random(7)
    a = Client(c.a.host)
    logs = {p: [] for p in range(40)}
    for step in range(12):
        if step == 6:
            c.start_day(1)
        for p in rng.sample(range(40), 12) + [0, 1] + (list(range(40)) if step == 0 else []):
            count = 400 if p == 0 else rng.randint(1, 5)
            logs[p] += put(a, [f"{p}-{step}-{i}-".encode() + b"x" * rng.choice([0, 10, 2000 if p < 3 else 50]) for i in range(count)], p)
    c.sync()
    for r in c.replicas:
        for max_bytes in (500, 100_000, 8 << 20):
            r.restart()  # So that the records are not in the buffer.
            client = Client(r.host)
            eventually(lambda: client.fetch(logs[0][0][0], wait_ms=0)[0] == 0, "the replica to be ready", 60)
            starts = {p: rng.randint(0, len(log)) for p, log in logs.items()}
            if max_bytes == 500:  # One batch per request, so not everything.
                starts[0] = len(logs[0]) - 20
            found = follow(client, logs, starts, max_bytes)
            for p, log in logs.items():
                assert found[p] == log[starts[p]:], f"Partition {p}, {max_bytes} bytes per request"


@test(partitions=6, table_settings=", max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1")
def removed_parts_in_a_common_read(c):
    """A missing block in the middle is skipped and reported, a consumer before the oldest record gets an error, the others go on."""
    a = Client(c.a.host)

    def put_all(prefix, partitions):
        """In one part."""
        items = {p: values(f"{prefix}{p}-", 2) for p in partitions}
        answers = a.produce({p: encode_batch(v) for p, v in items.items()})
        assert not any(error for error, _ in answers.values()), answers
        return {p: [(answers[p][1] + i, x) for i, x in enumerate(v)] for p, v in items.items()}

    logs = put_all("first", [0]) | put_all("second", range(1, 6))
    lost = put(a, values("lost", 2), 3)
    last = put_all("last", range(6))
    c.sync()
    c.b.restart()
    b = Client(c.b.host)
    eventually(lambda: b.offsets(timestamp=-2) == (0, logs[0][0][0]), "the replica to be ready", 60)
    for block in (lost[0][0], logs[0][0][0]):
        number = (block >> 20) & (1 << 27) - 1
        part = c.a.query(f"SELECT name FROM system.parts WHERE active AND table = 'kafka_log' AND min_block_number = {number}")
        c.a.query(f"ALTER TABLE kafka_log DROP PART '{part}'", alter_sync=2)
    result = eventually(lambda: (lambda x: x[0][0] == OUT_OF_RANGE and x)(b.fetch_many({p: logs[p][0][0] for p in range(6)}, wait_ms=0)), "the error")
    assert all(result[p][0] in (0, STORAGE_ERROR) for p in range(1, 6)), result
    found = follow(b, {p: logs[p] + last[p] for p in range(1, 6)}, {}, 1 << 20)
    assert found == {p: logs[p] + last[p] for p in range(1, 6)}
    assert c.b.query("SELECT sum(value) FROM system.events WHERE event = 'KafkaProtocolRemovedRanges'") == "1"


@test(partitions=1024, replicas=1)
def very_wide_request_takes_few_queries(c):
    """Also when nearly all partitions are idle, but their consumers are before newer records of others."""
    a = Client(c.a.host, timeout=120)
    answers = a.produce({p: encode_batch([b"x"]) for p in range(1024)})
    assert not any(error for error, _ in answers.values())
    first = {p: offset for p, (_, offset) in answers.items()}
    busy = put(a, values("busy", 500), 7)
    c.a.restart()
    a = Client(c.a.host, timeout=120)
    eventually(lambda: a.fetch(first[0], wait_ms=0)[0] == 0, "the replica to be ready", 60)
    queries = lambda: int(c.a.query("SELECT sum(value) FROM system.events WHERE event = 'SelectQuery'"))
    before = queries()
    result = a.fetch_many(first, wait_ms=0, max_bytes=8 << 20)
    assert all(result[p][0] == 0 and result[p][3][0] == (first[p], b"x") for p in first)
    result = a.fetch_many({p: o + 1 for p, o in first.items()}, wait_ms=0, max_bytes=8 << 20)
    assert result[7][3] == busy and not any(x[0] or x[3] for p, x in result.items() if p != 7)
    assert queries() - before < 40


# --- compression ---

CORRUPT, TOO_LARGE, UNKNOWN_SESSION, UNSUPPORTED = 2, 10, 70, 76


@test()
def compressed_batches_are_stored(c):
    """The table has the same as without compression, and a repeated batch is recognized."""
    a, b = Client(c.a.host), Client(c.b.host)
    log = []
    for codec in (0, GZIP, SNAPPY, LZ4, ZSTD):
        items = [b"x" * 3000, None, b"", bytes(range(256)) * 300, f"codec{codec}".encode()]
        keys, headers = [None, b"key", b"", b"k" * 200, b"\0"], [[], [(b"a", b"1"), (b"a", None)], [], [(b"h", b"v" * 500)], []]
        batch = encode_batch(items, producer_id=100 + codec, epoch=0, sequence=0, keys=keys, headers=headers, codec=codec)
        (error, base), = a.produce({0: batch}, version=7).values()
        assert error == 0, (codec, error)
        assert b.produce({0: batch}, version=7)[0] == (0, base), "Not recognized as a repeated batch"
        log += [(base + i, *x) for i, x in enumerate(zip(keys, items, headers))]
    for client in (a, b):
        assert client.read(log[0][0], len(log), whole=True) == log
    c.sync()
    assert c.b.query("SELECT count(), countIf(value = repeat('x', 3000)), sum(length(value)) FROM kafka_log") == f"25\t5\t{sum(len(x[2] or b'') for x in log)}"


def consumers_get(name, codec):
    @test(endpoint=f"<compression>{name}</compression>")
    def check(c):
        """From memory and from the table. What does not get smaller stays as it is."""
        a = Client(c.a.host)
        log = put(a, [b'{"event":"page_view","number":%d}' % i for i in range(500)])
        single = put(a, [os.urandom(100)])
        c.sync()
        for source in ("memory", "table"):
            for r in c.replicas:
                if source == "table":
                    r.restart()
                client = Client(r.host)
                eventually(lambda: client.fetch(log[0][0], wait_ms=0, version=10)[0] == 0, "the replica to be ready", 60)
                assert client.read(log[0][0], 501, version=10) == log + single, source
                raw = client.fetch(log[0][0], version=10, raw=True)[3]
                assert codecs(raw)[0] == codec and len(raw) < 8000, (source, codecs(raw), len(raw))
                assert codecs(client.fetch(single[0][0], version=10, raw=True)[3]) == [0], source
                # Clients that only know older versions of `Fetch` cannot read zstd.
                assert client.fetch(log[0][0], version=9)[0] == (UNSUPPORTED if codec == ZSTD else 0)
    check.__name__ = f"consumers_get_{name}"
    globals()[check.__name__] = check


for _name, _codec in (("gzip", GZIP), ("snappy", SNAPPY), ("lz4", LZ4), ("zstd", ZSTD)):
    consumers_get(_name, _codec)


@test()
def bad_compressed_batches_are_rejected(c):
    a = Client(c.a.host)
    good = values("good", 3)

    def error(batch, version=7):
        return a.produce({0: batch}, version=version)[0][0]

    for codec in (GZIP, SNAPPY, LZ4, ZSTD):
        whole = encode_batch(good, codec=codec)[61:]
        for payload in (b"", b"\0", whole[:-1], whole[:len(whole) // 2], whole + b"garbage", b"\xff" * 100):
            assert error(encode_batch(good, codec=codec, payload=payload)) == CORRUPT, (codec, payload)
    # Sizes that lie, in both variants of snappy.
    java = b"\x82SNAPPY\0" + struct.pack(">ii", 1, 1)
    for payload in (b"\xff\xff\xff\xff\x07", java, java + b"\x7f\xff\xff\xff", java + struct.pack(">i", 5) + b"\xff\xff\xff\xff\x07"):
        assert error(encode_batch(good, codec=SNAPPY, payload=payload)) == CORRUPT, payload
    for codec in (5, 6, 7):
        assert error(encode_batch(good, codec=codec, payload=b"x")) == UNSUPPORTED
    assert error(encode_batch(good, codec=ZSTD), version=6) == UNSUPPORTED
    assert error(encode_batch(good, codec=LZ4), version=3) == 0
    assert c.a.query("SELECT count() FROM kafka_log") == "3"


@test(replicas=1, partitions=100)
def small_request_cannot_fill_the_memory(c):
    """A few kilobytes can hold gigabytes."""
    a = Client(c.a.host, timeout=120)
    from wire import compress

    def record(size):
        body = b"\0\0\0" + varint(-1) + varint(size) + bytes(size) + varint(0)
        return varint(len(body)) + body

    before = c.a.rss_mb()
    for codec in (GZIP, LZ4, ZSTD):
        bomb = encode_batch([b""], codec=codec, payload=compress(codec, record((16 << 20) + 1)))
        assert a.produce({0: bomb}, version=7)[0][0] == TOO_LARGE, codec
    assert a.produce({0: encode_batch([b""], codec=ZSTD, payload=zstd_of_zeros(1 << 34))}, version=7)[0][0] == TOO_LARGE
    # Many records in one batch take much more memory than their bytes.
    empty = b"".join(varint(6 + len(varint(i)) - 1) + b"\0\0" + varint(i) + varint(-1) + varint(-1) + varint(0) for i in range(100_000))
    assert a.produce({0: encode_batch([b""] * 100_000, codec=ZSTD, payload=compress(ZSTD, empty))}, version=7)[0][0] == 0
    # Each of these is allowed, but not 100 of them at once. Those that did not fit can be repeated.
    large = encode_batch([b""], codec=ZSTD, payload=compress(ZSTD, record(15 << 20)))
    assert len(large) < 2000
    errors = [error for error, _ in a.produce({p: large for p in range(100)}, version=7).values()]
    assert set(errors) == {0, STORAGE_ERROR} and errors.count(0) <= 34, errors
    assert c.a.rss_mb() - before < 3000, (before, c.a.rss_mb())
    put(Client(c.a.host), values("after", 3))


def zstd_of_zeros(size):
    from compression import zstd
    out, compressor, chunk = b"", zstd.ZstdCompressor(), bytes(1 << 24)
    for _ in range(size // len(chunk)):
        out += compressor.compress(chunk)
    return out + compressor.flush()


# --- SQL inserts ---

COLUMNS = "(topic, partition_id, timestamp_ms, key, value, headers)"


def sql_values(*items, partition=0):
    return f"INSERT INTO kafka_log {COLUMNS} VALUES " + ", ".join(f"('orders', {partition}, 1700000000000, 'k', '{x}', [('h', 'v')])" for x in items)


def check_offsets(c):
    """Unique, and without gaps in every block."""
    for r in c.replicas:
        assert r.query(f"SELECT count() - uniqExact(topic, partition_id, {OFFSET}) FROM kafka_log") == "0"
        assert r.query("SELECT count() FROM (SELECT count() AS n, max(ordinal) AS last FROM kafka_log GROUP BY _partition_id, _block_number, topic, partition_id HAVING last != n - 1)") == "0"


@test(partitions=2)
def sql_inserts_reach_consumers(c):
    """On every server, together with the records of producers, also with a wrong day and position from the client."""
    clients = [Client(r.host) for r in c.replicas]
    start = put(clients[0], values("first", 1))
    c.a.query(sql_values("a", "b"), async_insert=0)
    c.b.query(sql_values("c", "d", "e"), async_insert=1, wait_for_async_insert=1)
    put(clients[1], values("middle", 1))
    c.a.query("INSERT INTO kafka_log SELECT 'orders', 0, generateUUIDv4(), 7, 0, toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), NULL, 'f' || number, [] FROM numbers(2)")
    c.b.query("INSERT INTO kafka_log (topic, partition_id, value) VALUES ('orders', 1, 'other')")
    logs = [client.read(start[0][0], 9) for client in clients]
    assert logs[0] == logs[1] and logs[0] == sorted(logs[0])
    assert [v for _, v in logs[0]] == [b"first0", b"a", b"b", b"c", b"d", b"e", b"middle0", b"f0", b"f1"]
    assert clients[0].read(logs[0][1][0], 1, whole=True)[0] == (logs[0][1][0], b"k", b"a", [(b"h", b"v")])
    assert [v for _, v in clients[0].read(start[0][0], 1, 1)] == [b"other"]
    c.sync()
    check_offsets(c)
    for r in c.replicas:  # Now from the table.
        r.restart()
        assert Client(r.host).read(start[0][0], 9, timeout=60) == logs[0]


@test()
def only_tokens_make_sql_inserts_duplicates(c):
    """Two equal messages are two messages."""
    from concurrent.futures import ThreadPoolExecutor
    client = Client(c.a.host)
    start = put(client, values("first", 1))[0][0]
    expected = ["first0"]
    for is_async in (0, 1):
        options = dict(async_insert=is_async, wait_for_async_insert=1)
        for token in ("", "", f"t{is_async}", f"t{is_async}"):
            c.a.query(sql_values(f"equal{is_async}"), insert_deduplication_token=token, **options)
        expected += [f"equal{is_async}"] * 3
    # Some inserts of a common block are duplicates. The others still have offsets without gaps.
    def insert(i):
        c.a.query(sql_values(f"x{i}", f"y{i}"), async_insert=1, wait_for_async_insert=1, insert_deduplication_token=f"t{i % 2}" if i % 3 == 0 else f"new{i}",
                  async_insert_use_adaptive_busy_timeout=0, async_insert_busy_timeout_max_ms=1000)
    with ThreadPoolExecutor(12) as pool:
        list(pool.map(insert, range(12)))
    expected += [f"{x}{i}" for i in range(12) if i % 3 for x in "xy"]
    c.sync()
    check_offsets(c)
    found = [v.decode() for _, v in client.read(start, len(expected))]
    assert found[:7] == expected[:7] and sorted(found) == sorted(expected), found
    assert not client.fetch(client.offsets()[1], wait_ms=200)[3]
    assert c.b.query("SELECT count() FROM kafka_log") == str(len(expected))


@test(partitions=4, buckets=3)
def large_sql_inserts_get_offsets(c):
    """More rows of one partition than a block has offsets, many keys in random order, and rows from a materialized view."""
    client = Client(c.b.host)
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT 'orders', 0, toString(number) FROM numbers(2500000)", timeout=120, max_insert_threads=1, max_threads=1,
              min_insert_block_size_rows=2000000, min_insert_block_size_bytes=0)
    assert c.a.query("SELECT max(ordinal) + 1 FROM kafka_log") == str(1 << 20)
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT if(number % 3, 'orders', 'payments'), 1 + cityHash64(number) % 3, toString(number) FROM numbers(300000)", timeout=120)
    c.a.query("CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id")
    c.a.query("CREATE MATERIALIZED VIEW to_kafka TO kafka_log AS SELECT 'payments' AS topic, 0::Int32 AS partition_id, toString(id) AS value FROM events")
    c.a.query("INSERT INTO events SELECT number FROM numbers(1000)")
    c.sync()
    assert c.b.query("SELECT count(), uniqExact(topic, partition_id, value) FROM kafka_log") == "2801000\t2801000"
    check_offsets(c)
    first = int(c.b.query(f"SELECT min({OFFSET}) FROM kafka_log WHERE topic = 'payments' AND partition_id = 0"))
    assert [v for _, v in client.read(first, 1000, 0, topic="payments")] == values("", 1000)
    # Around the end of a block with all offsets.
    offsets = [int(x) for x in c.b.query(f"SELECT {OFFSET} AS o FROM kafka_log WHERE topic = 'orders' AND partition_id = 0 ORDER BY o LIMIT 10 OFFSET {(1 << 20) - 5}").split()]
    assert [o for o, _ in client.read(offsets[0], 10)][:10] == offsets
    c.a.query("DROP TABLE to_kafka")
    c.a.query("DROP TABLE events")


@test(partitions=4)
def sql_insert_copies_records(c):
    """`INSERT SELECT` passes on columns as they are stored, here `partition_id` as a sparse column."""
    client = Client(c.a.host)
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT 'orders', if(number % 100 = 7, 3, 0), toString(number) FROM numbers(1000)")
    assert c.a.query("SELECT DISTINCT serialization_kind FROM system.parts_columns WHERE table = 'kafka_log' AND active AND column = 'partition_id'") == "Sparse"
    c.a.query("INSERT INTO kafka_log SELECT * FROM kafka_log", max_threads=1)
    c.sync()
    check_offsets(c)
    for partition, numbers in ((3, range(7, 1000, 100)), (0, [i for i in range(1000) if i % 100 != 7])):
        first = int(c.a.query(f"SELECT min({OFFSET}) FROM kafka_log WHERE partition_id = {partition}"))
        assert sorted(int(v) for _, v in client.read(first, 2 * len(numbers), partition)) == sorted([*numbers, *numbers])


@test()
def sql_insert_does_not_go_to_the_previous_day(c):
    """The next day begins right before its commit. Consumers may have gone on, so it must fail."""
    from concurrent.futures import ThreadPoolExecutor
    a, b = Client(c.a.host), Client(c.b.host)
    first = put(a, values("first", 1))
    c.a.query("SYSTEM ENABLE FAILPOINT rmt_commit_part_pause_before_multi")
    with ThreadPoolExecutor(1) as pool:
        insert = pool.submit(c.a.query, sql_values("late"), True, 60, async_insert=0)
        c.a.query("SYSTEM WAIT FAILPOINT rmt_commit_part_pause_before_multi PAUSE")
        c.start_day(1)
        c.a.query("SYSTEM DISABLE FAILPOINT rmt_commit_part_pause_before_multi")
        try:
            answer = insert.result()
        except RuntimeError as error:
            answer = str(error)
    assert "A new day has begun" in answer, answer
    c.a.query(sql_values("repeated"), async_insert=0)
    for client in (a, b):
        log = client.read(first[0][0], 2)
        assert [v for _, v in log] == [b"first0", b"repeated"] and log[1][0] >> 47 == (first[0][0] >> 47) + 1, log


# --- many channels ---

UNKNOWN_TOPIC, BAD_EPOCH = 3, 71


class Session:
    """Follows partitions like a client with a fetch session: it only sends what changed."""

    def __init__(self, host, positions, **options):
        self.client, self.positions, self.options = Client(host), dict(positions), options
        self.found = {key: [] for key in positions}
        error, self.id, result = self.client.fetch_session(0, 0, self.positions, **options)
        assert error == 0 and self.id > 0 and set(result) == set(positions), (error, result.keys())
        self.epoch, self.changed = 1, {}
        self.take(result)

    def take(self, result):
        for key, (error, records) in result.items():
            assert error == 0, (key, error)
            records = [r for r in records if r[0] >= self.positions[key]]
            self.found[key] += records
            if records:
                self.positions[key] = self.changed[key] = records[-1][0] + 1

    def poll(self, forget=()):
        changed, self.changed = self.changed, {}
        error, session, result = self.client.fetch_session(self.id, self.epoch, changed, forget, **self.options)
        assert error == 0 and session == self.id, error
        self.epoch += 1
        self.take(result)
        return result


@test(partitions=50)
def fetch_sessions_only_return_changes(c):
    a = Client(c.a.host)
    first = {("orders", p): put(a, [b"first"], p)[0][0] for p in range(50)}
    s = Session(c.b.host, first)
    eventually(lambda: (s.poll(), all(s.found.values()))[1], "the first records")
    assert s.poll() == {}
    more = put(a, values("more", 3), 7)
    eventually(lambda: (lambda r: r and (r.keys(), s.found["orders", 7][1:]) == ({("orders", 7)}, more))(s.poll()), "the change")
    # What the session forgets is not returned, what it adds is.
    s.poll(forget=[("orders", 7)])
    put(a, [b"unseen"], 7)
    seen = put(a, [b"seen"], 8)
    eventually(lambda: s.poll().keys() == {("orders", 8)}, "the other partition")
    assert s.found["orders", 8][1:] == seen and s.found["orders", 7][1:] == more
    s.positions["orders", 7] = s.changed["orders", 7] = more[0][0]
    eventually(lambda: s.poll().keys() == {("orders", 7)}, "the partition that was added again")
    # Errors do not change the session. Each connection has its own.
    assert s.client.fetch_session(s.id, s.epoch + 1, {})[0] == BAD_EPOCH
    assert s.client.fetch_session(s.id + 1, s.epoch, {})[0] == UNKNOWN_SESSION
    assert Client(c.b.host).fetch_session(s.id, s.epoch, {})[0] == UNKNOWN_SESSION
    s.poll()
    # Without a session, everything is returned, and the previous session has ended.
    assert set(s.client.fetch_many({p: first["orders", p] for p in range(5)}, version=10)) == set(range(5))
    assert s.client.fetch_session(s.id, s.epoch, {})[0] == UNKNOWN_SESSION


@test(partitions=30)
def fetch_sessions_miss_nothing(c):
    """Small responses, while records arrive through both servers. A busy partition must not starve the others."""
    import threading
    a = Client(c.a.host)
    start = {("orders", p): put(a, [b"start"], p)[0][0] for p in range(30)}
    logs, failed = [{}, {}], []

    def write(i):
        try:
            client = Client(c.replicas[i].host)
            for step in range(60):
                for p in (0, 1 + (step * 7 + i) % 29):
                    logs[i].setdefault(("orders", p), []).extend(put(client, [f"{i}-{step}-{n}".encode() + b"x" * 300 for n in range(10 if p == 0 else 1)], p))
        except Exception as e:
            failed.append(e)

    threads = [threading.Thread(target=write, args=(i,)) for i in (0, 1)]
    sessions = [Session(r.host, start, max_bytes=4000, wait_ms=100) for r in c.replicas]
    for t in threads:
        t.start()
    while any(t.is_alive() for t in threads):
        for s in sessions:
            s.poll()
    assert not failed, failed
    expected = {key: sorted(logs[0].get(key, []) + logs[1].get(key, [])) for key in start}
    for s in sessions:
        eventually(lambda: (s.poll(), sum(map(len, s.found.values())) >= 30 + sum(map(len, expected.values())))[1], "all records", 60)
        assert {key: found[1:] for key, found in s.found.items()} == expected


@test(partitions=1000, topics="guild-*,orders")
def topics_of_a_pattern_exist(c):
    """There are too many to list them."""
    a = Client(c.a.host)
    records = a.produce({5: encode_batch([b"hello"])}, topic="guild-123456")
    assert records[5][0] == 0
    assert a.fetch_many({5: records[5][1]}, topic="guild-123456")[5][3] == [(records[5][1], b"hello")]
    assert a.produce({1: encode_batch([b"x"])}, topic="guil")[1][0] == UNKNOWN_TOPIC
    assert a.produce({1000: encode_batch([b"x"])}, topic="guild-1")[1000][0] == UNKNOWN_TOPIC
    everything = a.request(3, 4, struct.pack(">ib", -1, 0))
    assert b"orders" in everything and b"guild" not in everything
    assert b"guild-77" in a.request(3, 4, struct.pack(">ih", 1, 8) + b"guild-77" + b"\0")


@test(partitions=1000, topics="guild-*")
def idle_partitions_are_forgotten(c):
    """More partitions than the servers keep in memory. Consumers and offsets must not notice."""
    a = Client(c.a.host, timeout=120)
    key = lambda n: (f"guild-{n // 1000}", n % 1000)
    channels = [0, 999, 123456, 262144, 399999]
    starts = {}
    for n in channels:
        error, offset = a.produce({n % 1000: encode_batch([b"start"])}, topic=key(n)[0])[n % 1000]
        assert error == 0
        starts[key(n)] = offset
    waiting = [Session(r.host, starts) for r in c.replicas]
    for step in range(3):
        c.a.query(f"INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(intDiv(number, 1000))), number % 1000, 'step{step}' FROM numbers(400000)", timeout=120)
    c.sync()
    expected = [b"start", b"step0", b"step1", b"step2"]
    for i, r in enumerate(c.replicas):
        # A consumer that waited all the time, and one that comes now.
        for s in (waiting[i], Session(r.host, starts)):
            eventually(lambda: (s.poll(), all(len(x) >= 4 for x in s.found.values()))[1], "all records", 60)
            assert all([v for _, v in x] == expected for x in s.found.values()), s.found
        client = Client(r.host, timeout=120)
        for topic, p in starts:
            end = client.offsets(p, topic=topic)[1]
            assert end == s.found[topic, p][-1][0] + 1
            assert client.offsets(p, topic=topic, timestamp=-2) == (0, starts[topic, p])


@test(partitions=1000, topics="guild-*", replicas=1)
def wide_request_from_positions_far_apart(c):
    """Thousands of topics. Some consumers are deep in a large block, others at its start, after it or before a day without records."""
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(number % 3000)), 1, toString(number) FROM numbers(3000)")
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(if(number < 200000, 7, number % 3000))), 1, toString(number) FROM numbers(230000)")
    c.start_day(1)
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(number % 3000)), 1, 'last' FROM numbers(3000)")
    rows = c.a.query(f"SELECT topic, {OFFSET} AS offset, value FROM kafka_log ORDER BY topic, offset").splitlines()
    logs = {}
    for topic, offset, value in (row.split("\t") for row in rows):
        logs.setdefault((topic, 1), []).append((int(offset), value.encode()))
    c.a.restart()
    eventually(lambda: Client(c.a.host).offsets(1, topic="guild-7")[0] == 0, "the replica to be ready", 60)
    starts = {key: log[(i * 5) % len(log)][0] for i, (key, log) in enumerate(logs.items())}
    starts["guild-7", 1] = logs["guild-7", 1][199_000][0]
    expected = {key: [r for r in log if r[0] >= starts[key]] for key, log in logs.items()}
    s = Session(c.a.host, starts, max_bytes=1 << 20)
    eventually(lambda: (s.poll(), sum(map(len, s.found.values())) >= sum(map(len, expected.values())))[1], "all records", 60)
    assert s.found == expected


@test(partitions=1000, topics="guild-*")
def forgotten_partition_with_evicted_records(c):
    """Several blocks arrive at once and overflow the buffer. What was evicted has to be read from the table, also if the partition was forgotten."""
    filler = "INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(1 + intDiv(number, 1000))), number % 1000, 'x' FROM numbers(300000)"
    b = Client(c.b.host, timeout=120)
    b.offsets(0, topic="guild-0")  # From now on it follows the table.

    def follow():
        """`ListOffsets` waits until the server has everything in its buffer."""
        c.sync()
        assert b.offsets(0, topic="guild-1")[0] == 0

    c.a.query(filler)
    follow()
    c.b.query("SYSTEM STOP FETCHES kafka_log")
    for i in range(10):
        c.a.query(f"INSERT INTO kafka_log (topic, partition_id, value) SELECT 'guild-0', number, repeat(repeat('{i}', 1000), if(number = 0, 1000, 4500)) FROM numbers(2)")
    c.a.query("OPTIMIZE TABLE kafka_log FINAL", optimize_throw_if_noop=1)
    c.b.query("SYSTEM START FETCHES kafka_log")
    follow()
    for _ in range(2):  # The first one evicts these records of the first partition and some of the second one, the next one forgets the first.
        c.a.query(filler)
        follow()
    c.a.query("INSERT INTO kafka_log (topic, partition_id, value) VALUES ('guild-0', 0, 'last')")
    follow()
    start = b.offsets(0, topic="guild-0", timestamp=-2)[1]
    found = b.read(start, 11, topic="guild-0", max_bytes=1000)  # One record at a time.
    assert [v[:4] for _, v in found] == [str(i).encode() * 4 for i in range(10)] + [b"last"], [(o, v[:4]) for o, v in found]


@test(partitions=2)
def metadata_names_a_topic_once(c):
    a = Client(c.a.host)
    once = a.request(3, 4, struct.pack(">ih", 1, 6) + b"orders" + b"\0")
    assert a.request(3, 4, struct.pack(">i", 1000) + (struct.pack(">h", 6) + b"orders") * 1000 + b"\0")[4:] == once[4:]


def closes(client, action):
    try:
        action()
    except (ConnectionError, OSError):
        return True
    return False


TLS_PORT = 19094
KEYS = Path(__file__).resolve().parents[2] / "tests/config"


@test(default_user="", protocols=f"<kafka_tls><type>tls</type><impl>kafka</impl><port>{TLS_PORT}</port></kafka_tls>",
      server_config=f"<openSSL><server><certificateFile>{KEYS}/server-cert.pem</certificateFile><privateKeyFile>{KEYS}/server-key.pem</privateKeyFile>"
                    "<verificationMode>none</verificationMode></server></openSSL>")
def clients_log_in(c):
    for user in ("writer", "reader", "stranger"):
        c.a.query(f"CREATE USER {user} IDENTIFIED BY 'secret'")
    c.a.query("GRANT SELECT, INSERT ON kafka_log TO writer")
    c.a.query("GRANT SELECT ON kafka_log TO reader")
    host = c.a.host
    for version in (0, 1):
        w = Client(host)
        assert w.request(18, 0, b"")[:2] == b"\0\0", "The versions are known before the login"
        assert w.log_in("writer", "secret", version=version) == 0
        assert w.produce({0: encode_batch([b"x"])})[0][0] == 0
    assert Client(host).log_in("writer", "secret", identity="writer") == 0

    for user, password, options in (("writer", "wrong", {}), ("nobody", "secret", {}), ("", "", {}), ("writer", "secret", {"identity": "reader"}),
                                    ("writer", "secret\0more", {})):
        client = Client(host)
        assert client.log_in(user, password, **options) == 58, user
        assert closes(client, lambda: client.offsets()), "A failed login must end the connection"
    client = Client(host)
    assert client.log_in("writer", "secret", mechanism="SCRAM-SHA-256") == 33
    assert client.log_in("writer", "secret") == 0, "Clients can choose another mechanism"

    client = Client(host)
    assert closes(client, lambda: client.offsets()), "A login is required"
    client = Client(host)
    assert closes(client, lambda: client.request(36, 1, struct.pack(">i", 14) + b"\0writer\0secret")), "The handshake comes first"
    before = int(c.a.query("SELECT count() FROM kafka_log"))
    client = Client(host)
    assert closes(client, lambda: client.produce({0: encode_batch([b"x"])}))
    stranger = Client(host)
    assert stranger.log_in("stranger", "secret") == 0
    assert closes(stranger, lambda: stranger.offsets()), "The user cannot read the table"
    reader = Client(host)
    assert reader.log_in("reader", "secret") == 0
    assert closes(reader, lambda: reader.produce({0: encode_batch([b"x"])})) or int(c.a.query("SELECT count() FROM kafka_log")) == before
    assert int(c.a.query("SELECT count() FROM kafka_log")) == before, "Only the writer can insert"

    trust = ssl._create_unverified_context()
    secure = Client(host, port=TLS_PORT, tls=trust)
    assert secure.log_in("writer", "secret") == 0
    assert secure.produce({0: encode_batch([b"tls"])})[0][0] == 0
    end = secure.offsets()[1]
    assert secure.read(end - 1, 1)[0][1] == b"tls", "TLS"
    assert int(c.a.query("SELECT value FROM system.metrics WHERE metric = 'KafkaConnection'")) >= 2


@test(replicas=1, partitions=8, default_user="")
def users_do_not_share_inserts(c):
    """Batches that wait at the same time share an insert, but an insert has one user."""
    c.a.query("ALTER TABLE kafka_log ADD COLUMN stored_by String DEFAULT currentUser()")
    users = ("first", "second", "third")
    for user in users:
        c.a.query(f"CREATE USER {user} IDENTIFIED BY 'secret'")
        c.a.query(f"GRANT SELECT, INSERT ON kafka_log TO {user}")
    clients = [(user, Client(c.a.host)) for user in users for _ in range(4)]
    for user, client in clients:
        assert client.log_in(user, "secret") == 0
    for _ in range(20):
        for i, (user, client) in enumerate(clients):
            client.socket.sendall(client.frame(0, 3, client.produce_body({i % 8: encode_batch([user.encode()] * 3)})))
        for _, client in clients:
            client.response()
    rows = c.a.query("SELECT value, stored_by, count(), uniqExact(_block_number) < 80 FROM kafka_log GROUP BY ALL ORDER BY ALL")
    assert rows == "\n".join(f"{user}\t{user}\t240\t1" for user in users), rows


@test(replicas=1)
def the_default_user_can_be_replaced(c):
    c.a.query("CREATE USER writer IDENTIFIED BY 'secret'")
    c.a.query("GRANT SELECT, INSERT ON kafka_log TO writer")
    client = Client(c.a.host)
    assert client.produce({0: encode_batch([b"x"])})[0][0] == 0, "Without a login"
    client = Client(c.a.host)
    assert client.log_in("writer", "wrong") == 58, "Whoever tries to log in is not the default user"
    assert closes(client, lambda: client.offsets())
    client = Client(c.a.host)
    assert client.log_in("writer", "secret") == 0 and client.offsets()[0] == 0


@test(partitions=300)
def earliest_offsets_of_many_partitions(c):
    """They take no query for each partition, and lead to the first record."""
    a = Client(c.a.host)
    first = {p: o for p, (_, o) in a.produce({p: encode_batch([b"first"]) for p in range(300)}).items()}
    c.a.restart()
    a = Client(c.a.host)
    eventually(lambda: a.offsets()[0] == 0, "the replica to be ready", 60)
    queries = lambda: int(c.a.query("SELECT sum(value) FROM system.events WHERE event = 'SelectQuery'"))
    before = queries()
    data = a.request(2, 1, struct.pack(">iih", -1, 1, 6) + b"orders" + struct.pack(">i", 300) + b"".join(struct.pack(">iq", p, -2) for p in range(300)))
    offsets = {p: o for p, e, _, o in (struct.unpack_from(">ihqq", data, 16 + 22 * i) for i in range(300)) if e == 0}
    assert queries() - before < 20
    assert all(offsets[p] <= first[p] for p in range(300))
    found = a.fetch_many(offsets, wait_ms=0, max_bytes=8 << 20)
    assert all(found[p][0] == 0 and found[p][3] == [(first[p], b"first")] for p in range(300))


@test(replicas=1, default_user="")
def clients_without_a_login_take_little(c):
    c.a.query("CREATE USER writer IDENTIFIED BY 'secret'")
    c.a.query("GRANT SELECT, INSERT ON kafka_log TO writer")
    client = Client(c.a.host)
    assert closes(client, lambda: client.produce({0: encode_batch([b"x" * (1 << 20)])})), "A login is small"
    client = Client(c.a.host)
    client.socket.close()
    client = Client(c.a.host)
    assert client.log_in("writer", "secret") == 0
    assert client.produce({0: encode_batch([b"x" * (900 << 10)])})[0][0] == 0, "Large requests are allowed after it"


@test(replicas=1, default_user="", server_config="<handshake_timeout_milliseconds>2000</handshake_timeout_milliseconds>")
def a_slow_login_ends(c):
    """However the client divides it: one byte at a time, or with requests that need no login."""
    started = time.time()
    client = Client(c.a.host)
    def trickle():
        client.socket.sendall(struct.pack(">i", 1000))
        while time.time() - started < 20:
            client.socket.sendall(b"\0")
            time.sleep(0.2)
    assert closes(client, trickle) and time.time() - started < 6
    started = time.time()
    client = Client(c.a.host)
    def ask():
        while time.time() - started < 20:
            client.request(18, 0, b"")
            time.sleep(0.2)
    assert closes(client, ask) and time.time() - started < 6


@test(replicas=1, partitions=8)
def the_first_request_can_be_large(c):
    """A client without a login produces with its first request."""
    batches = {p: encode_batch([bytes([p]) * (900 << 10)]) for p in range(6)}
    assert all(error == 0 for error, _ in Client(c.a.host).produce(batches).values())


@test(replicas=1)
def headers_cannot_fill_the_memory(c):
    """An empty header takes 2 bytes, and in memory more than fifty."""
    client = Client(c.a.host)
    many = [[(b"", None)] * 1000]
    assert client.produce({0: encode_batch([b"x"], headers=many)})[0][0] == 0
    count = 7 << 20
    record = b"\0" + varint(0) + varint(0) + nullable(None) + nullable(b"x") + varint(count) + b"\0\1" * count
    payload = compress(4, varint(len(record)) + record)
    assert client.produce({0: encode_batch([b"x"], codec=4, payload=payload)}, version=7)[0][0] == 10
    assert client.produce({0: encode_batch([b"y"])})[0][0] == 0


@test(partitions=200)
def a_request_waits_once(c):
    """A replica that does not know its position answers within the limit, however many partitions a request has."""
    a = Client(c.a.host)
    a.produce({p: encode_batch([b"x"]) for p in range(200)})
    for keeper in c.keepers:
        keeper.stop(kill=True)
    c.b.query("SELECT 1")
    started = time.time()
    b = Client(c.b.host, timeout=60)
    data = b.request(2, 1, struct.pack(">iih", -1, 1, 6) + b"orders" + struct.pack(">i", 200) + b"".join(struct.pack(">iq", p, -1) for p in range(200)))
    assert time.time() - started < 12, time.time() - started
    assert all(struct.unpack_from(">ih", data, 16 + 22 * i)[1] for i in range(200))
