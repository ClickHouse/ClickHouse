#!/usr/bin/env python3
# Tags: zookeeper, no-shared-merge-tree
"""What producers and consumers of the Kafka protocol endpoint can rely on."""

import gzip
import os
import struct
import sys
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.realpath(__file__)), "helpers"))

from kafka_protocol import TOPIC, Client, create, drop, encode, query, varbytes, varint

COUNT = f"SELECT count() FROM kafka_protocol.log WHERE topic = '{TOPIC}'"


def records_survive():
    """Bytes, the difference between null and empty, repeated headers, and the time of the producer."""
    client, raw = Client(), bytes(range(256))
    records = [
        (None, None, []),
        (b"", b"", [(b"", None), (b"", b"")]),
        (raw, raw, [(b"trace", raw), (b"trace", None), (b"other", b""), (b"trace", b"last")]),
        (b"large", b"x" * 100000, []),
    ]
    error, offset = client.produce(encode(records, timestamp=1234567890123))
    assert error == 0
    expected = [(offset + i, *record) for i, record in enumerate(records)]
    assert client.read(offset, 4) == expected
    # A new position in the middle of a batch.
    assert Client().read(offset + 2, 2) == expected[2:]
    assert query(f"SELECT DISTINCT timestamp_ms FROM kafka_protocol.log WHERE topic = '{TOPIC}'") == "1234567890123"


def order_and_positions():
    client = Client()
    end = client.offset(partition=1)
    assert client.fetch(end, partition=1, wait_ms=0) == (0, end, []), "An empty partition is at its end"
    offsets = [client.produce(encode([b"%d" % i, b"%d+" % i]), partition=1)[1] for i in range(5)]
    assert offsets == sorted(offsets) and offsets[0] >= end
    found = client.read(end, 10, partition=1)
    assert [value for _, _, value, _ in found] == [x for i in range(5) for x in (b"%d" % i, b"%d+" % i)]
    assert client.offset(partition=1) == found[-1][0] + 1
    assert client.offset(partition=1, timestamp=-2) <= offsets[0]
    assert client.fetch(-5, partition=1)[0] == client.fetch(offsets[-1] + (1 << 50), partition=1)[0] == 1, "OFFSET_OUT_OF_RANGE"


def waiting_consumer():
    """It gets a record as soon as there is one, also from SQL."""
    consumer, producer = Client(), Client()
    end = consumer.offset(partition=2)
    for value in ("client", "sql"):
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(consumer.fetch, end, 2, 30000)
            if value == "sql":
                query(f"INSERT INTO kafka_protocol.log (topic, partition_id, value) VALUES ('{TOPIC}', 2, 'sql')")
            else:
                assert producer.produce(encode([b"client"]), partition=2)[0] == 0
            error, _, found = waiting.result()
        assert error == 0 and [x[2] for x in found] == [value.encode()], found
        end = found[-1][0] + 1


def idempotent_producer():
    client, other = Client(), Client()
    producer, epoch = client.init_producer()

    def send(to, sequence, *values, epoch=epoch):
        return to.produce(encode(values, (producer, epoch, sequence)), partition=3)

    first, second = send(client, 0, b"a", b"b"), send(other, 2, b"c")
    assert first[0] == second[0] == 0
    # A repeated batch gets its original offset on every connection.
    assert send(other, 0, b"a", b"b") == first and send(client, 2, b"c") == second
    assert send(client, 5, b"gap")[0] == 45, "OUT_OF_ORDER_SEQUENCE_NUMBER"
    assert send(other, 0, b"new", epoch=epoch + 1)[0] == 0
    assert send(client, 3, b"old epoch")[0] == 47, "INVALID_PRODUCER_EPOCH"
    # Of requests at the same time only one is stored.
    clients = [Client() for _ in range(8)]
    with ThreadPoolExecutor(8) as pool:
        for i in range(1, 6):
            answers = list(pool.map(lambda x: send(x, i, b"%d" % i, epoch=epoch + 1), clients))
            assert len({offset for error, offset in answers if not error}) == 1 and {e for e, _ in answers} <= {0, 56}, answers
    assert [x[2] for x in client.read(first[1], 9, partition=3)] == [b"a", b"b", b"c", b"new", b"1", b"2", b"3", b"4", b"5"]


def requests_in_flight():
    """Answers have the order of the requests, also if some fail at once. Requests without acknowledgement have no answer."""
    client = Client()
    before = client.offset()
    bodies = [client.produce_body(encode([b"%d" % i]), 99 if i % 5 == 3 else 0, acks=0 if i % 5 == 4 else 1) for i in range(20)]
    for body in bodies:
        client.send(0, 3, body)
    answers = [client.produced(client.receive()) for i in range(20) if i % 5 != 4]
    assert [error for error, _ in answers] == [3 if i % 5 == 3 else 0 for i in range(20) if i % 5 != 4], answers
    found = client.read(before, 16)
    assert [int(x[2]) for x in found] == [i for i in range(20) if i % 5 != 3]


def bad_requests():
    before = query(COUNT)
    client, good = Client(), encode([b"x", b"y"])
    for bad in (b"", good[:30], good[:-1], good[:70] + b"\1" + good[71:], encode([]), encode([b"x"], compressed=b"\x1f\x8b garbage")):
        assert client.produce(bad)[0] in (2, 87), bad
    # An empty header takes 2 bytes, and many more in memory.
    count = 1 << 19
    record = b"\0\0\0" + varbytes(None) + varbytes(b"x") + varint(count) + b"\0\1" * count
    assert client.produce(encode([b"x"], compressed=gzip.compress(varint(len(record)) + record)))[0] == 10, "MESSAGE_TOO_LARGE"
    for frame in (b"\xff\xff\xff\xff", struct.pack(">i", 1 << 30), struct.pack(">ihhih", 10, 0, 3, 1, 4), b"GET / HTTP/1.1\r\n\r\n"):
        for password in (None, "secret"):
            client = Client(password)
            client.socket.sendall(frame)
            client.socket.shutdown(1)
            try:
                assert client.file.read(1) == b"", frame
            except ConnectionResetError:
                pass
    # A request before the login.
    client = Client(None)
    client.send(0, 3, client.produce_body(good))
    try:
        assert client.file.read(1) == b""
    except ConnectionResetError:
        pass
    assert Client(None).log_in("wrong") == 58, "SASL_AUTHENTICATION_FAILED"
    assert query(COUNT) == before
    assert Client().produce(good)[0] == 0


create()
try:
    for test in (records_survive, order_and_positions, waiting_consumer, idempotent_producer, requests_in_flight, bad_requests):
        test()
        print(test.__name__, "OK")
finally:
    drop()
