#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - a NULL key of a record is stored as NULL into a `LowCardinality(Nullable(String))` column;
# - a record with a NULL key or value is rejected for a non-nullable column, rather than stored as an empty string;
# - a record with a header without a value is rejected, as the values of `headers` are not nullable;
# - `CreateTopics` rejects the configs of a topic that are not applied.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE lc_key (key LowCardinality(Nullable(String)), value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE with_headers (key String, value Nullable(String), headers Map(String, String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    print("NULL key into LowCardinality(Nullable(String)):", client.produce(f"{database}.lc_key", 0, record_batch([b"v1"], keys=[None])))
    print("NULL value into String:", client.produce(f"{database}.lc_key", 0, record_batch([None], keys=[b"k"])))
    print("NULL key into String:", client.produce(f"{database}.with_headers", 0, record_batch([b"v"], keys=[None])))
    print("NULL value into Nullable(String):", client.produce(f"{database}.with_headers", 0, record_batch([None], keys=[b"k1"], headers=[[("h", b"x")]])))
    print("a header without a value:", client.produce(f"{database}.with_headers", 0, record_batch([b"v"], keys=[b"k2"], headers=[[("h", None)]])))

    print("cleanup.policy = compact:", client.create_topic(f"{database}.compact", configs={"cleanup.policy": "compact"})[0])
    print("max.message.bytes:", client.create_topic(f"{database}.max_message_bytes", configs={"max.message.bytes": "1"})[0])
    print("cleanup.policy = delete:", client.create_topic(f"{database}.delete", configs={"cleanup.policy": "delete", "retention.ms": "1000"})[0])
PYEOF

$CLICKHOUSE_CLIENT -q "
    SELECT key IS NULL, value FROM lc_key;
    SELECT key, value IS NULL, headers FROM with_headers;
    SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN ('compact', 'max_message_bytes', 'delete') ORDER BY name;
"
