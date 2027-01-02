#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - a produced record without a timestamp (-1) is written as `NULL` into a nullable `timestamp` column;
# - a topic re-created with the same name in a database without the UUIDs of the tables
#   does not inherit the cached end offset of the dropped one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ORDINARY_DATABASE="${CLICKHOUSE_DATABASE}_ordinary"

# The warning about a deprecated `Ordinary` database is not a part of the result.
$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    CREATE TABLE ts (value String, timestamp Nullable(DateTime64(3))) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE DATABASE ${ORDINARY_DATABASE} ENGINE = Ordinary SETTINGS allow_deprecated_database_ordinary = 1;
    CREATE TABLE ${ORDINARY_DATABASE}.topic (value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO ${ORDINARY_DATABASE}.topic VALUES ('a'), ('b');
"

kafka_client()
{
    PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "$@"
}

kafka_client "${CLICKHOUSE_DATABASE}.ts" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, topic = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    print("without a timestamp:", client.produce(topic, 0, record_batch([b"a"], base_timestamp=-1)))
    print("with a timestamp:", client.produce(topic, 0, record_batch([b"b"], base_timestamp=1000000)))
PYEOF

$CLICKHOUSE_CLIENT -q "SELECT value, toUnixTimestamp64Milli(timestamp) FROM ts ORDER BY value"

end_offset()
{
    local block_number
    block_number=$($CLICKHOUSE_CLIENT -q "SELECT max(_block_number) FROM ${ORDINARY_DATABASE}.topic")
    kafka_client "${ORDINARY_DATABASE}.topic" "$block_number" <<'PYEOF'
import sys

from kafka_protocol_client import Client

host, port, topic, block_number = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4])

with Client(host, port) as client:
    error, offset = client.list_offset(topic, 0, -1)
    print("end offset:", error, offset - (block_number << 24))
PYEOF
}

end_offset

$CLICKHOUSE_CLIENT -q "
    DROP TABLE ${ORDINARY_DATABASE}.topic SYNC;
    CREATE TABLE ${ORDINARY_DATABASE}.topic (value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO ${ORDINARY_DATABASE}.topic VALUES ('c');
"

end_offset

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${ORDINARY_DATABASE} SYNC"
