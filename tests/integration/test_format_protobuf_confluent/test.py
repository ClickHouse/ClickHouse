import struct
from urllib.parse import quote

import pytest
import requests

from helpers.cluster import ClickHouseCluster
import helpers.kafka.common as k


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    with_kafka=True,
    with_secrets=True,
    env_variables={
        "KAFKA_IMAGE_TAG": "7.9.0",
        "KAFKA_SCHEMA_REGISTRY_IMAGE_TAG": "7.9.0",
        "KAFKA_ZOOKEEPER_IMAGE_TAG": "3.8",
        "KAFKA_ZOOKEEPER_SERVERS": "server.1=kafka_zookeeper:2888:3888;2181",
    },
)


@pytest.fixture(scope="module")
def kafka_cluster():
    try:
        cluster.start()
        instance.query("CREATE DATABASE IF NOT EXISTS test")
        yield cluster
    finally:
        cluster.shutdown()


def test_kafka_consume_protobuf_confluent(kafka_cluster):
    topic_name = f"protobuf_confluent_{k.random_string(6)}"
    admin_client = k.get_admin_client(kafka_cluster)
    auth = ("fixture-user", "test-only@registry")
    userinfo = ":".join(quote(part, safe="") for part in auth)
    port = kafka_cluster.schema_registry_auth_port
    sr_url = f"http://{userinfo}@{kafka_cluster.schema_registry_auth_host}:{port}"
    registry = f"http://localhost:{port}"

    def register(subject, schema, references=()):
        response = requests.post(
            f"{registry}/subjects/{subject}/versions",
            json={"schemaType": "PROTOBUF", "schema": schema, "references": references},
            auth=auth,
            timeout=10,
        )
        response.raise_for_status()
        return response.json()["id"]

    detail_subject = f"{topic_name}-detail"
    register(detail_subject, 'syntax = "proto3"; message Detail { uint32 score = 1; }')
    first_id = register(
        f"{topic_name}-value",
        """syntax = "proto3";
        import "detail.proto";
        import "google/protobuf/wrappers.proto";
        message Event { uint64 id = 1; string name = 2; google.protobuf.UInt64Value sequence = 5; }
        message Wrapper {
            map<string, uint32> counts = 1;
            repeated .Other.countsEntry other = 2;
            message Nested { uint64 id = 1; Detail detail = 3; }
        }
        message Other { message countsEntry { uint64 value = 1; } }""",
        [{"name": "detail.proto", "subject": detail_subject, "version": 1}],
    )
    second_id = register(
        f"{topic_name}-other",
        'syntax = "proto3"; message Event { uint64 id = 1; string name = 4; }',
    )

    def frame(schema_id, indexes, payload):
        return struct.pack(">BI", 0, schema_id) + indexes + payload

    with k.kafka_topic(admin_client, topic_name):
        k.kafka_produce(
            kafka_cluster,
            topic_name,
            [
                frame(first_id, b"\x00", b"\x08\x01\x12\x01A"),
                frame(first_id, b"\x04\x02\x00", b"\x08\x02\x1a\x02\x08\x07"),
                frame(second_id, b"\x00", b"\x08\x03\x22\x01C"),
                frame(first_id, b"\x00", b"\x08\x04\x12\x01D"),
            ],
        )
        instance.query(f"""
            CREATE TABLE test.protobuf_source (id UInt64, name String, detail_score UInt32)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic_name}',
                         kafka_group_name = '{topic_name}_group',
                         kafka_format = 'ProtobufConfluent',
                         format_protobuf_schema_registry_url = '{sr_url}';
            CREATE TABLE test.protobuf_sink (id UInt64, name String, detail_score UInt32)
                ENGINE = MergeTree ORDER BY id;
            CREATE MATERIALIZED VIEW test.protobuf_mv TO test.protobuf_sink AS
                SELECT * FROM test.protobuf_source;
        """)

        result = instance.query_with_retry(
            "SELECT * FROM test.protobuf_sink ORDER BY id",
            check_callback=lambda res: res.count("\n") == 4,
        )
        assert result == "1\tA\t0\n2\t\t7\n3\tC\t0\n4\tD\t0\n"

    # The same registry also supplies the schema for payloads with no Confluent prefix.
    raw_result = instance.query(f"""
        SELECT id, name FROM format(ProtobufSingle, 'id UInt64, name String', unhex('0805120145'))
        SETTINGS format_schema_source = 'schema_registry', format_schema = '{first_id}',
                 format_schema_message_name = 'Event', format_protobuf_schema_registry_url = '{sr_url}'
    """)
    assert raw_result == "5\tE\n"

    # An inferred schema and two length-delimited messages use the same registered descriptor.
    raw_result = instance.query(f"""
        SELECT id, name FROM format(Protobuf, unhex('050806120146050807120147')) ORDER BY id
        SETTINGS format_schema_source = 'schema_registry', format_schema = '{first_id}',
                 format_schema_message_name = 'Event', format_protobuf_schema_registry_url = '{sr_url}'
    """)
    assert raw_result == "6\tF\n7\tG\n"

    invalid_index = frame(first_id, b"\x02\x06", b"").hex()
    error = instance.query_and_get_error(f"""
        SELECT * FROM format(ProtobufConfluent, 'id UInt64', unhex('{invalid_index}'))
        SETTINGS format_protobuf_schema_registry_url = '{sr_url}'
    """)
    assert "Invalid top-level message index" in error
