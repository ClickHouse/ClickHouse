#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - a table where the columns `key`, `timestamp` or `headers` have other types than those of a record is not a topic;
# - the config `retention.ms` of a created topic keeps its milliseconds (the expiry time is rounded up to a second),
#   and a retention that would overflow (`Long.MAX_VALUE`) never expires the records, so the table has no `TTL`;
# - a row inserted with SQL without the column `timestamp` into a created topic has no timestamp (-1),
#   so it is not expired by the retention right away.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE good (id UInt64, key LowCardinality(Nullable(String)), timestamp Nullable(DateTime), headers Map(String, String))
    ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'JSONEachRow';
    INSERT INTO good VALUES (1, 'k1', '2026-01-01 00:00:00', map()), (2, NULL, NULL, map('h', 'v'));

    CREATE TABLE bad_key (id UInt64, key UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'JSONEachRow';
    CREATE TABLE bad_timestamp (id UInt64, timestamp String) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'JSONEachRow';
    CREATE TABLE bad_headers (id UInt64, headers String) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'JSONEachRow';
    CREATE TABLE bad_header_values (id UInt64, headers Map(String, UInt64)) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'JSONEachRow';
    INSERT INTO bad_headers VALUES (1, 'payload');
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    error, high_watermark, batches, _ = client.fetch(f"{database}.good", 0, 0)
    print("good:", error, sum(len(batch) for batch in batches))
    for table in ["bad_key", "bad_timestamp", "bad_headers", "bad_header_values"]:
        print(f"{table}:", client.fetch(f"{database}.{table}", 0, 0)[0])

    print("retention:", client.create_topic(f"{database}.retention", configs={"retention.ms": str(2**63 - 1)})[0])
    print("retention of 1 ms:", client.create_topic(f"{database}.retention_1", configs={"retention.ms": "1"})[0])
    print("retention of 1 hour:", client.create_topic(f"{database}.retention_hour", configs={"retention.ms": "3600000"})[0])
PYEOF

$CLICKHOUSE_CLIENT -q "
    INSERT INTO retention_hour (value) VALUES ('x');
    OPTIMIZE TABLE retention_hour FINAL;
    SELECT value, toUnixTimestamp64Milli(timestamp) FROM retention_hour;
"

$CLICKHOUSE_CLIENT -q "
    SELECT name, extract(create_table_query, 'TTL .* SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name IN ('retention', 'retention_1') ORDER BY name;
"
