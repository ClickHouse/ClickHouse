"""Quick tests, faster than 30 seconds"""

import json
import logging

import confluent_kafka
import kafka.errors
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry
import helpers.kafka.common as k


# protoc --version
# libprotoc 3.0.0
# # to create kafka_pb2.py
# protoc --python_out=. kafka.proto


# TODO: add test for run-time offset update in CH, if we manually update it on Kafka side.
# TODO: add test for SELECT LIMIT is working.


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/kafka.xml",
        "configs/named_collection.xml",
        "configs/dead_letter_queue.xml",
        "configs/disable_insertion.xml"
    ],
    user_configs=["configs/users.xml"],
    with_kafka=True,
    with_zookeeper=True,  # For Replicated Table
    macros={
        "kafka_broker": "kafka1",
        "kafka_topic_old": k.KAFKA_TOPIC_OLD,
        "kafka_group_name_old": k.KAFKA_CONSUMER_GROUP_OLD,
        "kafka_topic_new": k.KAFKA_TOPIC_NEW,
        "kafka_group_name_new": k.KAFKA_CONSUMER_GROUP_NEW,
        "kafka_client_id": "instance",
        "kafka_format_json_each_row": "JSONEachRow",
    },
    clickhouse_path_dir="clickhouse_path",
    cpu_limit=5,
    stay_alive=True,
)


# Fixtures
@pytest.fixture(scope="module")
def kafka_cluster():
    try:
        cluster.start()
        kafka_id = instance.cluster.kafka_docker_id
        print(("kafka_id is {}".format(kafka_id)))
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def kafka_setup_teardown():
    k.clean_test_database_and_topics(instance, cluster)
    yield  # run test


# Tests
def test_kafka_json_without_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    messages = ""
    for i in range(25):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    k.kafka_produce(kafka_cluster, "json", [messages])

    messages = ""
    for i in range(25, 50):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    k.kafka_produce(kafka_cluster, "json", [messages])

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'json',
                     kafka_group_name = 'json',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_protobuf(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 0, 20)
    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 20, 1)
    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 21, 29)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb',
                     kafka_group_name = 'pb',
                     kafka_format = 'Protobuf',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'kafka.proto:KeyValuePair';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_string_field_on_first_position_in_protobuf(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # https://github.com/ClickHouse/ClickHouse/issues/12615
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 0, 20
    )
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 20, 1
    )
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 21, 29
    )

    instance.query(f"""
CREATE TABLE test.{kafka_table} (
    username String,
    timestamp Int32
  ) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka1:19092',
    kafka_topic_list = 'string_field_on_first_position_in_protobuf',
    kafka_group_name = 'string_field_on_first_position_in_protobuf',
    kafka_format = 'Protobuf',
    kafka_commit_on_select = 1,
    kafka_schema = 'social:User';
    """)

    result = instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
    expected = """\
John Doe 0	1000000
John Doe 1	1000001
John Doe 2	1000002
John Doe 3	1000003
John Doe 4	1000004
John Doe 5	1000005
John Doe 6	1000006
John Doe 7	1000007
John Doe 8	1000008
John Doe 9	1000009
John Doe 10	1000010
John Doe 11	1000011
John Doe 12	1000012
John Doe 13	1000013
John Doe 14	1000014
John Doe 15	1000015
John Doe 16	1000016
John Doe 17	1000017
John Doe 18	1000018
John Doe 19	1000019
John Doe 20	1000020
John Doe 21	1000021
John Doe 22	1000022
John Doe 23	1000023
John Doe 24	1000024
John Doe 25	1000025
John Doe 26	1000026
John Doe 27	1000027
John Doe 28	1000028
John Doe 29	1000029
John Doe 30	1000030
John Doe 31	1000031
John Doe 32	1000032
John Doe 33	1000033
John Doe 34	1000034
John Doe 35	1000035
John Doe 36	1000036
John Doe 37	1000037
John Doe 38	1000038
John Doe 39	1000039
John Doe 40	1000040
John Doe 41	1000041
John Doe 42	1000042
John Doe 43	1000043
John Doe 44	1000044
John Doe 45	1000045
John Doe 46	1000046
John Doe 47	1000047
John Doe 48	1000048
John Doe 49	1000049
"""
    assert TSV(result) == TSV(expected)


def test_kafka_protobuf_no_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb_no_delimiter',
                     kafka_group_name = 'pb_no_delimiter',
                     kafka_format = 'ProtobufSingle',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'kafka.proto:KeyValuePair';
    """)

    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 0, 20
    )
    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 20, 1
    )
    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 21, 29
    )

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_protobuflist(kafka_cluster):
    """Test ProtobufList format with Kafka engine.
    https://github.com/ClickHouse/ClickHouse/issues/78746
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    topic = f"pb_list_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    with k.kafka_topic(admin_client, topic):
        # Produce 3 separate Kafka messages, each a ProtobufList envelope
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 0, 20)
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 20, 1)
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 21, 29)

        instance.query(f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value String)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic}',
                         kafka_group_name = '{topic}',
                         kafka_format = 'ProtobufList',
                         kafka_commit_on_select = 1,
                         kafka_schema = 'kafka_protobuflist.proto:KeyValuePair';
        """)

        result = ""
        while True:
            result += instance.query(
                f"SELECT * FROM test.{kafka_table}", ignore_error=True
            )
            if k.kafka_check_result(result):
                break

        k.kafka_check_result(result, True)


def test_kafka_protobuf_transaction_oneof(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (
                date String,
                buy_payment_cash_value Float64,
                buy_payment_card_value Float64,
                buy_vendor_name String,
                buy_items_bought Int32,
                sell_payment_cash_value Float64,
                sell_payment_card_value Float64,
                sell_customer_name String,
                sell_items_sold Int32,
                payment_details Enum8('omitted' = 0, 'buy' = 2, 'sell' = 3),
                buy_payment_value Enum8('omitted' = 0, 'cash_value' = 1, 'card_value' = 2),
                sell_payment_value Enum8('omitted' = 0, 'cash_value' = 1, 'card_value' = 2),
            )
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb_transaction_oneof',
                     kafka_group_name = 'pb_transaction_oneof',
                     kafka_format = 'Protobuf',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'oneof_transaction.proto:Transaction';
    """)

    k.kafka_produce_protobuf_transaction_oneof(
        kafka_cluster, "pb_transaction_oneof", 0, 1
    )

    expected="1000000	10	0	dell	1	0	0		0	buy	cash_value	omitted\n"
    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result,  ref_string=expected):
            break

    k.kafka_check_result(result, True,  ref_string=expected)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_materialized_view(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "mv"

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;
        DROP TABLE IF EXISTS test.{kafka_table};

        {create_query_generator(kafka_table, "key UInt64, value UInt64", topic_list=topic_name, consumer_group="mv")};
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
            SELECT * FROM test.{kafka_table};
    """
    )

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view", check_callback=k.kafka_check_result
        )

        k.kafka_check_result(result, True)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table};
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_transactional_producer(kafka_cluster, create_query_generator):
    """
    A producer writes to the topic in transactions and aborts some of them. The consumer reads
    only what is committed (`isolation.level` is `read_committed` by default): it skips the
    records of the aborted transactions and the transaction markers, keeps the records written
    without a transaction, and continues after an aborted transaction at the end of the partition.
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    topic_name = f"transactional_producer_{suffix}"
    timeout = 60

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={"kafka_flush_interval_ms": 1000},
        )
        instance.query(f"""
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        producer = confluent_kafka.Producer(
            {
                "bootstrap.servers": f"localhost:{kafka_cluster.kafka_port}",
                "transactional.id": topic_name,
            }
        )
        producer.init_transactions(timeout)

        def messages(keys, value):
            return [json.dumps({"key": key, "value": value}) for key in keys]

        def on_delivery(error, _message):
            assert error is None, f"Failed to deliver a message: {error}"

        def begin_transaction(keys, value):
            producer.begin_transaction()
            for message in messages(keys, value):
                producer.produce(topic_name, message, on_delivery=on_delivery)
            # `abort_transaction` drops the records that are not sent yet, and the test needs
            # the aborted records in the log: otherwise there is nothing to skip.
            assert producer.flush(timeout) == 0

        def check(expected):
            assert_eq_with_retry(
                instance,
                f"SELECT key, value FROM test.{kafka_table}_view ORDER BY key",
                "".join(f"{key}\t{value}\n" for key, value in expected),
                retry_count=120,
            )

        # An aborted transaction at the beginning of the partition.
        begin_transaction(range(0, 10), "aborted")
        producer.abort_transaction(timeout)

        begin_transaction(range(10, 20), "committed")
        producer.commit_transaction(timeout)

        expected = [(key, "committed") for key in range(10, 20)]
        check(expected)

        # From here on the consumer follows the end of the partition, so it can meet a transaction
        # that is still open. Records written without a transaction while a transaction is open
        # come after its records: they are not returned until it ends, and stay when it is aborted.
        begin_transaction(range(20, 30), "aborted")
        k.kafka_produce(kafka_cluster, topic_name, messages(range(30, 40), "no transaction"))
        producer.abort_transaction(timeout)

        begin_transaction(range(40, 50), "committed")
        producer.commit_transaction(timeout)

        # An aborted transaction at the end of the partition.
        begin_transaction(range(50, 60), "aborted")
        producer.abort_transaction(timeout)

        expected += [(key, "no transaction") for key in range(30, 40)]
        expected += [(key, "committed") for key in range(40, 50)]
        check(expected)

        # The consumer is at the end of the partition, after the records and the marker of the
        # aborted transaction, and it has to continue from there.
        begin_transaction(range(60, 70), "committed")
        producer.commit_transaction(timeout)

        expected += [(key, "committed") for key in range(60, 70)]
        check(expected)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table};
        """)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (
            k.generate_new_create_table_query,
            r"Saved offset [0-9]+ for topic-partition \[recreate_kafka_table:[0-9]+",
        ),
        (
            k.generate_old_create_table_query,
            "Committed offset [0-9]+.*recreate_kafka_table",
        ),
    ],
)
def test_kafka_recreate_kafka_table(kafka_cluster, create_query_generator, log_line):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    log_line = f"{kafka_table}.*{log_line}"

    """
    Checks that materialized view work properly after dropping and recreating the Kafka table.
    """
    topic_name = "recreate_kafka_table"
    thread_per_consumer = k.must_use_thread_per_consumer(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name, num_partitions=6):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group="recreate_kafka_table_group",
            settings={
                "kafka_num_consumers": 4,
                "kafka_flush_interval_ms": 1000,
                "kafka_skip_broken_messages": 1048577,
                "kafka_thread_per_consumer": thread_per_consumer,
            },
        )

        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {create_query};

            CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        messages = []
        for i in range(120):
            messages.append(json.dumps({"key": i, "value": i}))
        k.kafka_produce(kafka_cluster, "recreate_kafka_table", messages)

        instance.wait_for_log_line(log_line, repetitions=6)

        instance.query(f"DROP TABLE test.{kafka_table}")

        instance.rotate_logs()

        k.kafka_produce(kafka_cluster, "recreate_kafka_table", messages)

        instance.query(create_query)

        instance.wait_for_log_line(log_line, repetitions=6)

        # data was not flushed yet (it will be flushed 7.5 sec after creating MV)
        assert int(instance.query_with_retry(sql=f"SELECT count() FROM test.{kafka_table}_view", check_callback=lambda x: x == 240)) == 240

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_view;
        """)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_old_create_table_query, "Committed offset {offset}"),
        (
            k.generate_new_create_table_query,
            r"Saved offset [0-9]+ for topic-partition \[{topic}:[0-9]+\]",
        ),
    ],
)
def test_librdkafka_compression(kafka_cluster, create_query_generator, log_line):
    """
    Regression for UB in snappy-c (that was used in librdkafka, which is not used anymore),
    backport pr is [1].

      [1]: https://github.com/ClickHouse-Extras/librdkafka/pull/3

    Example of corruption:

        2020.12.10 09:59:56.831507 [ 20 ] {} <Error> void DB::StorageKafka::threadFunc(size_t): Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'foo"}': (while reading the value of key value): (at row 1)

    To trigger this regression there should be duplicated messages

    Original reproducer is:
    $ gcc --version |& fgrep gcc
    gcc (GCC) 10.2.0
    $ yes foobarbaz | fold -w 80 | head -n10 >| in-…
    $ make clean && make CFLAGS='-Wall -g -O2 -ftree-loop-vectorize -DNDEBUG=1 -DSG=1 -fPIC'
    $ ./verify in
    final comparision of in failed at 20 of 100

    """

    supported_compression_types = ["gzip", "snappy", "lz4", "zstd", "uncompressed"]

    messages = []
    expected = []

    value = "foobarbaz" * 10
    number_of_messages = 50
    for i in range(number_of_messages):
        messages.append(json.dumps({"key": i, "value": value}))
        expected.append(f"{i}\t{value}")

    expected = "\n".join(expected)

    admin_client = k.get_admin_client(kafka_cluster)

    for compression_type in supported_compression_types:
        suffix = k.random_string(6)
        kafka_table = f"kafka_{suffix}"
        current_log_line = f"{kafka_table}.*{log_line}"

        logging.debug(("Check compression {}".format(compression_type)))

        # Use suffix in topic name to avoid stale messages from previous failed runs
        topic_name = "test_librdkafka_compression_{}_{}".format(compression_type, suffix)
        topic_config = {"compression.type": compression_type}
        with k.kafka_topic(admin_client, topic_name, config=topic_config):
            instance.query(f"""{{create_query}};

                CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                    ENGINE = MergeTree()
                    ORDER BY key;

                CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                    SELECT * FROM test.{kafka_table};
            """.format(
                    create_query=create_query_generator(
                        kafka_table,
                        "key UInt64, value String",
                        topic_list=topic_name,
                        format="JSONEachRow",
                        settings={"kafka_flush_interval_ms": 1000},
                    ),
                )
            )

            k.kafka_produce(kafka_cluster, topic_name, messages)

            instance.wait_for_log_line(current_log_line.format(offset=number_of_messages, topic=topic_name))
            result = instance.query(
                f"SELECT * FROM test.{kafka_table}_view ORDER BY key"
            )
            assert TSV(result) == TSV(expected)

            instance.query(f"DROP TABLE test.{kafka_table} SYNC")
            instance.query(f"DROP TABLE test.{kafka_table}_consumer SYNC")
            instance.query(f"DROP TABLE test.{kafka_table}_view SYNC")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_new_create_table_query, k.generate_old_create_table_query],
)
def test_kafka_materialized_view_with_subquery(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "mysq"
    logging.debug(f"Using topic {topic_name}")

    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
    )
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;

        {create_query};
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
            SELECT * FROM (SELECT * FROM test.{kafka_table});
    """)

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        k.kafka_check_result(result, True)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_many_materialized_views(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = f"mmv-{k.get_topic_postfix(create_query_generator)}"
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}-group",
    )

    # A streaming loop keeps the materialized views it started with, so one that began before the
    # second view existed commits without it; detaching and re-attaching joins it before producing.
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table}_view1;
        DROP TABLE IF EXISTS test.{kafka_table}_view2;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer1;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer2;
        {create_query};
        CREATE TABLE test.{kafka_table}_view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.{kafka_table}_view2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer1 TO test.{kafka_table}_view1 AS
            SELECT * FROM test.{kafka_table};
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer2 TO test.{kafka_table}_view2 AS
            SELECT * FROM test.{kafka_table};

        DETACH TABLE test.{kafka_table} SYNC;
        ATTACH TABLE test.{kafka_table};
    """)

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        # query_with_retry returns the last (possibly short) snapshot once its retry
        # budget is spent, so use a larger budget like the single-view test above to
        # let each view receive all rows before the assertion below.
        result1 = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view1",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )
        result2 = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view2",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer1;
            DROP TABLE test.{kafka_table}_consumer2;
            DROP TABLE test.{kafka_table}_view1;
            DROP TABLE test.{kafka_table}_view2;
        """)

        assert k.kafka_check_result(result1), f"view1 got: {result1!r}"
        assert k.kafka_check_result(result2), f"view2 got: {result2!r}"

@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_flush_on_big_message(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # Create batches of messages of size ~100Kb
    kafka_messages = 1000
    batch_messages = 1000
    topic_name = "flush" + k.get_topic_postfix(create_query_generator)
    messages = [
        json.dumps({"key": i, "value": "x" * 100}) * batch_messages
        for i in range(kafka_messages)
    ]
    k.kafka_produce(kafka_cluster, topic_name, messages)

    admin_client = k.get_admin_client(kafka_cluster)

    with k.existing_kafka_topic(admin_client, topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={"kafka_max_block_size": 10},
        )

        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                ENGINE = MergeTree
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        received = False
        while not received:
            try:
                offsets = admin_client.list_consumer_group_offsets(topic_name)
                for topic, offset in list(offsets.items()):
                    if topic.topic == topic_name and offset.offset == kafka_messages:
                        received = True
                        break
            except kafka.errors.GroupCoordinatorNotAvailableError:
                continue

        while True:
            result = instance.query(f"SELECT count() FROM test.{kafka_table}_view")
            if int(result) == kafka_messages * batch_messages:
                break

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        assert (
            int(result) == kafka_messages * batch_messages
        ), "ClickHouse lost some messages: {}".format(result)


def test_kafka_virtual_columns(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }
    with k.kafka_topic(k.get_admin_client(kafka_cluster), "virt1", config=topic_config):
        instance.query(f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = 'virt1',
                        kafka_group_name = 'virt1',
                        kafka_commit_on_select = 1,
                        kafka_format = 'JSONEachRow';
        """)

        messages = ""
        for i in range(25):
            messages += json.dumps({"key": i, "value": i}) + "\n"
        k.kafka_produce(kafka_cluster, "virt1", [messages], 0)

        messages = ""
        for i in range(25, 50):
            messages += json.dumps({"key": i, "value": i}) + "\n"
        k.kafka_produce(kafka_cluster, "virt1", [messages], 0)

        result = ""
        while True:
            result += instance.query(
                f"""SELECT _key, key, _topic, value, _offset, _partition, _timestamp = 0 ? '0000-00-00 00:00:00' : toString(_timestamp) AS _timestamp FROM test.{kafka_table}""",
                ignore_error=True,
            )
            if k.kafka_check_result(result, False, "test_kafka_virtual1.reference"):
                break

        k.kafka_check_result(result, True, "test_kafka_virtual1.reference")
