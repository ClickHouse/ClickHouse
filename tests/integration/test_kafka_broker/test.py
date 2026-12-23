import json
import time
from contextlib import closing

import pytest
from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
nodes = [
    cluster.add_instance(
        f"node{i}",
        main_configs=["configs/kafka.xml", "configs/brokers.xml", f"configs/broker{i}.xml"],
        ipv4_address=f"10.5.93.{10 + i}",
        with_zookeeper=True,
        stay_alive=True,
    )
    for i in (1, 2, 3)
]
a, b, _ = nodes


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for index, node in enumerate(nodes):
            node.query(f"""
                CREATE TABLE kafka_log
                (
                    topic String, partition_id Int32, batch_id UUID, ordinal UInt32,
                    timestamp_ms Int64, inserted_at DateTime64(3, 'UTC'), key Nullable(String), value Nullable(String),
                    headers Array(Tuple(String, Nullable(String)))
                )
                ENGINE = ReplicatedMergeTree('/kafka_log', 'r{index}')
                PARTITION BY toDate(inserted_at)
                ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
                SETTINGS assign_kafka_offsets = 1, enable_block_number_column = 1, enable_block_offset_column = 1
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
            "message.timeout.ms": 30000,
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
            # `earlier` is confirmed, so a smaller end would be wrong.
            with pytest.raises(KafkaException):
                client.get_watermark_offsets(partition, timeout=10)
            assert replay(client, "payments", 0, base, 1) == [
                (base, None, b"base", None)
            ]
            assert client.consume(1, timeout=1) == []
        finally:
            b.query("SYSTEM START FETCHES kafka_log")
        b.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
        b.query("OPTIMIZE TABLE kafka_log FINAL SETTINGS alter_sync = 2")
        assert replay(client, "payments", 0, base + 1, 2) == [
            (earlier, None, b"earlier", None),
            (later, None, b"later", None),
        ]
        assert client.get_watermark_offsets(partition, timeout=10) == (base, later + 1)


def test_empty_partition_cursor():
    with consumer(a, "empty", eof=True) as client:
        partition = TopicPartition("orders", 0)
        low, high = client.get_watermark_offsets(partition, timeout=10)
        assert low == high
        client.assign([TopicPartition("orders", 0, high)])
        eof = client.poll(30)
        assert eof is not None and eof.error().code() == KafkaError._PARTITION_EOF
        offset = produce(a, "orders", 0, [(None, b"first", None)])[0]
        message = client.poll(30)
        assert message is not None and message.error() is None
        assert (message.offset(), message.value()) == (offset, b"first")


@pytest.mark.parametrize("codec", ["gzip", "snappy", "lz4", "zstd"])
def test_compressed_batches(codec):
    """The client decides from the versions of the requests whether it can compress, and does not report if it cannot."""
    sent = []
    producer = Producer(
        {
            "bootstrap.servers": f"{a.ip_address}:19093",
            "compression.type": codec,
            "statistics.interval.ms": 100,
            "stats_cb": lambda text: sent.append(json.loads(text)["tx_bytes"]),
        }
    )
    offsets = []
    values = [f"{codec} {i} ".encode() * 1000 for i in range(200)]
    for value in values:
        producer.produce(
            "payments",
            value,
            partition=0,
            on_delivery=lambda error, message: offsets.append(message.offset()),
        )
    assert producer.flush(30) == 0
    while not sent or not sent[-1]:
        producer.poll(0.1)
    assert sent[-1] < sum(map(len, values)) / 4, "Not compressed"
    with consumer(a, codec) as client:
        messages = replay(client, "payments", 0, offsets[0], 200)
        assert [(offset, value) for offset, _, value, _ in messages] == list(
            zip(offsets, values)
        )


def test_idempotent_producer_survives_a_dead_server():
    """The default settings of the client, which knows the other brokers only from the first one."""
    producer = Producer({"bootstrap.servers": f"{a.ip_address}:19093"})
    confirmed = []

    def delivered(error, message):
        assert error is None, error
        confirmed.append(message.value())

    values = [str(i).encode() for i in range(3000)]
    for i, value in enumerate(values):
        producer.produce("payments", value, partition=1, on_delivery=delivered)
        if i % 100 == 99:
            producer.poll(0.01)
        if i == 1500:
            # Something is stored, and something is still in flight.
            while not confirmed:
                producer.poll(0.1)
            a.stop_clickhouse(kill=True)
    try:
        assert producer.flush(120) == 0
        assert confirmed == values
        b.query("SYSTEM SYNC REPLICA kafka_log")
        assert (
            b.query("""
                SELECT count(), uniqExact(value) FROM kafka_log
                WHERE topic = 'payments' AND partition_id = 1
            """)
            == "3000\t3000\n"
        )
        with consumer(b, "after") as client:
            messages = replay(client, "payments", 1, OFFSET_BEGINNING, 3000)
            assert [value for _, _, value, _ in messages] == values
    finally:
        a.start_clickhouse()


def test_kafka_table_engine():
    """The clients of ClickHouse itself: a table produces, two servers share the partitions in a consumer group."""
    for node in (a, b):
        node.query("""
            CREATE TABLE queue (id UInt64, text String) ENGINE = Kafka
            SETTINGS kafka_broker_list = '10.5.93.11:19093,10.5.93.12:19093', kafka_topic_list = 'events',
                kafka_group_name = 'engine', kafka_format = 'JSONEachRow', kafka_num_consumers = 1;
            CREATE TABLE received (id UInt64, text String, partition UInt64, offset UInt64) ENGINE = MergeTree ORDER BY id;
            CREATE MATERIALIZED VIEW receive TO received AS
                SELECT id, text, _partition AS partition, _offset AS offset FROM queue;
        """)
    rows = "SELECT number AS id, repeat(toString(number), 20) AS text"
    both = "SELECT * FROM received UNION ALL SELECT * FROM remote('10.5.93.12', default.received)"
    summary = f"SELECT count(), uniqExact(id), uniqExact(partition), sum(cityHash64(id, text)) FROM ({both})"
    try:
        a.query(f"INSERT INTO queue {rows} FROM numbers(5000)")
        # SQL inserts into the log itself reach the engine as well.
        a.query(f"""
            INSERT INTO kafka_log (topic, partition_id, value)
            SELECT 'events', id % 2, toJSONString(map('id', toString(id), 'text', text)) FROM ({rows} FROM numbers(5000, 5000))
        """)
        checksum = a.query(f"SELECT sum(cityHash64(id, text)) FROM ({rows} FROM numbers(10000))")
        assert_eq_with_retry(a, summary, f"10000\t10000\t2\t{checksum}", retry_count=120)
        assert a.query(f"""
            SELECT count() FROM ({both}) AS r FULL JOIN (SELECT * FROM kafka_log WHERE topic = 'events') AS l
            ON r.partition = l.partition_id AND r.id = JSONExtract(assumeNotNull(l.value), 'id', 'UInt64')
            WHERE r.offset % 1048576 != l.ordinal
        """) == "0\n"
    finally:
        for node in (a, b):
            for table in ("receive", "queue", "received"):
                node.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_consumer_group_survives_a_dead_coordinator():
    def member():
        client = Consumer(
            {
                "bootstrap.servers": f"{b.ip_address}:19093",
                "group.id": "shared",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 6000,
            }
        )
        client.subscribe(["orders"])
        return client

    def add(prefix, node=b):
        records = [(None, f"{prefix}{i}".encode(), None) for i in range(50)]
        for partition in (0, 1):
            produce(node, "orders", partition, records)
        return {(p, value) for p in (0, 1) for _, value, _ in records}

    def consume(members, expected):
        found = set()
        deadline = time.monotonic() + 90
        while not expected <= found:
            assert time.monotonic() < deadline, len(expected - found)
            for client in members:
                messages = [m for m in client.consume(100, timeout=0.2) if not m.error()]
                found |= {(m.partition(), m.value()) for m in messages}
                if messages:
                    try:
                        client.commit(asynchronous=False)
                    except KafkaException:
                        pass  # Another member gets them again.

    with closing(member()) as first, closing(member()) as second:
        consume([first, second], add("before"))
        coordinator = int(
            b.query("""
                SELECT value FROM system.zookeeper
                WHERE path = '/kafka_log/kafka_groups/groups/shared' AND name = 'owner'
            """)
        )
        nodes[coordinator - 1].stop_clickhouse(kill=True)
        try:
            survivor = nodes[coordinator % 3]
            consume([first, second], add("after", survivor))
        finally:
            nodes[coordinator - 1].start_clickhouse()
    # A new member continues after the committed offsets.
    with closing(member()) as third:
        last = add("last")
        consume([third], last)
