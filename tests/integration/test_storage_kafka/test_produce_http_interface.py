import logging

import pytest

from helpers.cluster import ClickHouseCluster
import helpers.kafka.common as k
from helpers.test_tools import TSV

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/kafka.xml", "configs/named_collection.xml"],
    user_configs=["configs/users.xml"],
    with_kafka=True,
    with_zookeeper=True,  # For Replicated Table
    macros={
        "kafka_broker": "kafka1",
        "kafka_topic_old": "old",
        "kafka_group_name_old": "old",
        "kafka_topic_new": "new",
        "kafka_group_name_new": "new",
        "kafka_client_id": "instance",
        "kafka_format_json_each_row": "JSONEachRow",
    },
    clickhouse_path_dir="clickhouse_path",
)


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
    instance.query("DROP DATABASE IF EXISTS test; CREATE DATABASE test;")
    # logging.debug("kafka is available - running test")
    yield  # run test


def test_kafka_produce_http_interface_row_based_format(kafka_cluster):
    # reproduction of #61060 with validating the written messages
    admin_client = k.get_admin_client(kafka_cluster)

    topic_prefix = "http_row_"

    # It is important to have:
    # - long enough messages
    # - enough messages
    # I don't know the exact requirement for message sizes, but it doesn't reproduce with short messages
    # For the number of messages it seems like at least 3 messages is necessary
    expected_key = "01234567890123456789"
    expected_value = "aaaaabbbbbccccc"

    insert_query_end = f"(key, value) VALUES ('{expected_key}', '{expected_value}'), ('{expected_key}', '{expected_value}'), ('{expected_key}', '{expected_value}')"
    insert_query_template = "INSERT INTO {table_name} " + insert_query_end

    extra_settings = {
        "Protobuf": ", kafka_schema = 'string_key_value.proto:StringKeyValuePair'",
        "ProtobufList": ", kafka_schema = 'string_key_value_list.proto:StringKeyValuePair'",
        "CapnProto": ", kafka_schema='string_key_value:StringKeyValuePair'",
        "Template": ", format_template_row='string_key_value.format'",
    }

    # Only the formats that can be used both and input and output format are tested
    # Reasons to exclude following formats:
    #  - JSONStrings: not actually an input format
    #  - ProtobufSingle: I cannot make it work to parse the messages. Probably something is broken,
    #    because the producer can write multiple rows into a same message, which makes them impossible to parse properly. Should added after #67549 is fixed.
    formats_to_test = [
        "TabSeparated",
        "TabSeparatedRaw",
        "TabSeparatedWithNames",
        "TabSeparatedWithNamesAndTypes",
        "TabSeparatedRawWithNames",
        "TabSeparatedRawWithNamesAndTypes",
        "Template",
        "CSV",
        "CSVWithNames",
        "CSVWithNamesAndTypes",
        "CustomSeparated",
        "CustomSeparatedWithNames",
        "CustomSeparatedWithNamesAndTypes",
        "Values",
        "JSON",
        "JSONColumns",
        "JSONColumnsWithMetadata",
        "JSONCompact",
        "JSONCompactColumns",
        "JSONEachRow",
        "JSONStringsEachRow",
        "JSONCompactEachRow",
        "JSONCompactEachRowWithNames",
        "JSONCompactEachRowWithNamesAndTypes",
        "JSONCompactStringsEachRow",
        "JSONCompactStringsEachRowWithNames",
        "JSONCompactStringsEachRowWithNamesAndTypes",
        "JSONObjectEachRow",
        "BSONEachRow",
        "TSKV",
        "Protobuf",
        "ProtobufList",
        "Avro",
        "Parquet",
        "Arrow",
        "ArrowStream",
        "ORC",
        "RowBinary",
        "RowBinaryWithNames",
        "RowBinaryWithNamesAndTypes",
        "Native",
        "CapnProto",
        "MsgPack",
    ]
    for format in formats_to_test:
        logging.debug(f"Creating tables and writing messages to {format}")
        topic = topic_prefix + format
        k.kafka_create_topic(admin_client, topic)

        extra_setting = extra_settings.get(format, "")

        # kafka_max_rows_per_message is set to 2 to make sure every format produces at least 2 messages, thus increasing the chance of catching a bug
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.view_{topic};
            DROP TABLE IF EXISTS test.consumer_{topic};
            CREATE TABLE test.kafka_writer_{topic} (key String, value String)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = '{topic}',
                        kafka_group_name = '{topic}',
                        kafka_format = '{format}',
                        kafka_max_rows_per_message = 2 {extra_setting};

            CREATE TABLE test.kafka_{topic} (key String, value String)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = '{topic}',
                        kafka_group_name = '{topic}',
                        kafka_format = '{format}' {extra_setting};

            CREATE MATERIALIZED VIEW test.view_{topic} Engine=Log AS
                SELECT key, value FROM test.kafka_{topic};
            """
        )
        instance.http_query(
            insert_query_template.format(table_name="test.kafka_writer_" + topic),
            method="POST",
        )

    expected = f"""\
{expected_key}\t{expected_value}
{expected_key}\t{expected_value}
{expected_key}\t{expected_value}
"""
    # give some times for the readers to read the messages
    for format in formats_to_test:
        logging.debug(f"Checking result for {format}")
        topic = topic_prefix + format

        result = instance.query_with_retry(
            f"SELECT * FROM test.view_{topic}",
            check_callback=lambda res: res.count("\n") == 3,
        )

        assert TSV(result) == TSV(expected)

        k.kafka_delete_topic(admin_client, topic)


def test_kafka_produce_http_interface_single_column_format(kafka_cluster):
    # Test formats that only support a single column: LineAsString, RawBLOB, Npy
    admin_client = k.get_admin_client(kafka_cluster)

    topic_prefix = "http_single_col_"

    formats_to_test = {
        "LineAsString": {
            "column_def": "line String",
            "values": "('01234567890123456789'), ('aaaaabbbbbccccc'), ('some_other_value')",
            "expected": "01234567890123456789\naaaaabbbbbccccc\nsome_other_value\n",
            "max_rows_per_message": 2,
        },
        "RawBLOB": {
            "column_def": "data String",
            "values": "('01234567890123456789'), ('aaaaabbbbbccccc'), ('some_other_value')",
            "expected": "01234567890123456789\naaaaabbbbbccccc\nsome_other_value\n",
            # RawBLOB concatenates rows without delimiters, so only 1 row per message can round-trip
            "max_rows_per_message": 1,
        },
        "Npy": {
            "column_def": "value UInt64",
            "values": "(1), (2), (3)",
            "expected": "1\n2\n3\n",
            "max_rows_per_message": 2,
        },
    }

    for format, config in formats_to_test.items():
        logging.debug(f"Creating tables and writing messages to {format}")
        topic = topic_prefix + format
        k.kafka_create_topic(admin_client, topic)

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.view_{topic};
            DROP TABLE IF EXISTS test.consumer_{topic};
            CREATE TABLE test.kafka_writer_{topic} ({config["column_def"]})
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = '{topic}',
                        kafka_group_name = '{topic}',
                        kafka_format = '{format}',
                        kafka_max_rows_per_message = {config["max_rows_per_message"]};

            CREATE TABLE test.kafka_{topic} ({config["column_def"]})
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = '{topic}',
                        kafka_group_name = '{topic}',
                        kafka_format = '{format}';

            CREATE MATERIALIZED VIEW test.view_{topic} Engine=Log AS
                SELECT * FROM test.kafka_{topic};
            """
        )

        col_name = config["column_def"].split()[0]
        instance.http_query(
            f"INSERT INTO test.kafka_writer_{topic} ({col_name}) VALUES {config['values']}",
            method="POST",
        )

    for format, config in formats_to_test.items():
        logging.debug(f"Checking result for {format}")
        topic = topic_prefix + format

        result = instance.query_with_retry(
            f"SELECT * FROM test.view_{topic}",
            check_callback=lambda res: res.count("\n") == 3,
        )

        assert TSV(result) == TSV(config["expected"]), f"Format {format}: expected {config['expected']!r}, got {result!r}"

        k.kafka_delete_topic(admin_client, topic)


def test_kafka_messages_without_utf8_bom(kafka_cluster):
    # The messages are parts of one stream, so `output_format_write_utf8_bom` has no effect on them.
    admin_client = k.get_admin_client(kafka_cluster)

    topic = "messages_without_utf8_bom"
    k.kafka_create_topic(admin_client, topic)

    instance.query(
        f"""
        CREATE TABLE test.kafka_writer (value String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                    kafka_topic_list = '{topic}',
                    kafka_group_name = '{topic}',
                    kafka_format = 'CSV',
                    kafka_max_rows_per_message = 1;
        """
    )
    instance.query(
        "INSERT INTO test.kafka_writer SETTINGS output_format_write_utf8_bom = 1 VALUES ('a'), ('b')"
    )

    messages = k.kafka_consume_with_retry(
        kafka_cluster, topic, expected_messages=2, need_decode=False
    )
    assert sorted(messages) == [b'"a"\n', b'"b"\n']

    k.kafka_delete_topic(admin_client, topic)


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
