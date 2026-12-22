from contextlib import closing

import pytest
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
nodes = [
    cluster.add_instance(name, main_configs=["configs/kafka.xml"], with_zookeeper=True)
    for name in ("node1", "node2")
]
a, b = nodes


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for index, node in enumerate(nodes):
            node.query(f"""
                CREATE TABLE kafka_log
                (
                    topic String, partition_id Int32, batch_id UUID, ordinal UInt32,
                    timestamp_ms Int64, key Nullable(String), value Nullable(String),
                    headers Array(Tuple(String, Nullable(String)))
                )
                ENGINE = ReplicatedMergeTree('/kafka_log', 'r{index}')
                ORDER BY (topic, partition_id, batch_id, ordinal)
                SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1
            """)
        yield
    finally:
        cluster.shutdown()


def produce(node, topic, partition, records):
    producer = Producer(
        {
            "bootstrap.servers": f"{node.ip_address}:19092",
            "acks": 1,
            "enable.idempotence": False,
            "message.timeout.ms": 5000,
        }
    )
    offsets = []

    def delivered(error, message):
        assert error is None
        offsets.append(message.offset())

    for key, value, headers in records:
        producer.produce(
            topic, value, key, partition, headers=headers, on_delivery=delivered
        )
    assert producer.flush(10) == 0
    assert len(offsets) == len(records)
    return offsets


def consumer(node, name, *, eof=False):
    return closing(
        Consumer(
            {
                "bootstrap.servers": f"{node.ip_address}:19092",
                "group.id": name,
                "enable.auto.commit": False,
                "enable.partition.eof": eof,
                "auto.offset.reset": "error",
            }
        )
    )


def replay(client, topic, partition, start, count):
    client.assign([TopicPartition(topic, partition, start)])
    messages = client.consume(count, timeout=10)
    assert len(messages) == count
    for msg in messages:
        assert msg.error() is None
        assert (msg.topic(), msg.partition()) == (topic, partition)
    return [(m.offset(), m.key(), m.value(), m.headers()) for m in messages]


def test_independent_cursors():
    records = [
        (None, b"\x00\xff", [("tag", b"first"), ("tag", b"second")]),
        (b"key", None, None),
        (b"", b"", None),
    ]
    offsets = produce(a, "orders", 1, records)
    assert a.query("""
        SELECT hex(key), hex(value), headers FROM kafka_log
        WHERE topic = 'orders' AND partition_id = 1 ORDER BY _block_number, ordinal
    """) == "\\N\t00FF\t[('tag','first'),('tag','second')]\n6B6579\t\\N\t[]\n\t\t[]\n"
    b.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
    expected = [(offset, *record) for offset, record in zip(offsets, records)]
    with consumer(a, "first") as first, consumer(b, "second") as second:
        assert replay(first, "orders", 1, offsets[0], 3) == expected
        assert replay(second, "orders", 1, offsets[1], 2) == expected[1:]


def test_ingest_through_replication_gap():
    def append(node, value):
        return produce(node, "payments", 0, [(None, value, None)])[0]

    base = append(a, b"base")
    b.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
    with consumer(b, "resume") as client:
        partition = TopicPartition("payments", 0)
        b.query("SYSTEM STOP FETCHES kafka_log")
        try:
            earlier = append(a, b"earlier")
            later = append(b, b"later")
            assert base < earlier < later
            assert b.query("""
                SELECT value FROM kafka_log WHERE topic = 'payments' ORDER BY _block_number
            """) == "base\nlater\n"
            assert client.get_watermark_offsets(partition, timeout=10) == (
                base,
                base + 1,
            )
        finally:
            b.query("SYSTEM START FETCHES kafka_log")
        b.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
        b.query("OPTIMIZE TABLE kafka_log FINAL SETTINGS alter_sync = 2")
        assert replay(client, "payments", 0, base + 1, 2) == [
            (earlier, None, b"earlier", None),
            (later, None, b"later", None),
        ]


def test_empty_partition_cursor():
    with consumer(a, "empty", eof=True) as client:
        partition = TopicPartition("orders", 0)
        assert client.get_watermark_offsets(partition, timeout=10) == (0, 0)
        client.assign([TopicPartition("orders", 0, 0)])
        eof = client.poll(5)
        assert eof is not None and eof.error().code() == KafkaError._PARTITION_EOF
        offset = produce(a, "orders", 0, [(None, b"first", None)])[0]
        message = client.poll(5)
        assert message is not None and message.error() is None
        assert (message.offset(), message.value()) == (offset, b"first")


def test_reject_unsupported_durability():
    producer = Producer(
        {
            "bootstrap.servers": f"{a.ip_address}:19092",
            "acks": "all",
            "enable.idempotence": False,
            "message.timeout.ms": 5000,
        }
    )
    errors = []
    producer.produce(
        "payments",
        b"must not commit",
        partition=1,
        on_delivery=lambda error, _: errors.append(error.code()),
    )
    assert producer.flush(10) == 0
    assert errors == [KafkaError.INVALID_REQUIRED_ACKS]
    assert (
        a.query(
            "SELECT count() FROM kafka_log WHERE topic = 'payments' AND partition_id = 1"
        )
        == "0\n"
    )
