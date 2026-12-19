#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`): a produced record without a timestamp (-1) is rejected
# with `INVALID_TIMESTAMP` (32) by a non-nullable `timestamp` column that cannot store -1 millisecond
# (`DateTime` would clamp it to 1970, `DateTime64(0)` would round it to -1 second),
# and is stored as is in `DateTime64(3)`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ts_datetime (value String, timestamp DateTime) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE ts_datetime64_0 (value String, timestamp DateTime64(0)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE ts_datetime64_3 (value String, timestamp DateTime64(3)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    for table in ["ts_datetime", "ts_datetime64_0", "ts_datetime64_3"]:
        topic = f"{database}.{table}"
        print(table, "without a timestamp:", client.produce(topic, 0, record_batch([b"a"], base_timestamp=-1)))
        print(table, "with a timestamp:", client.produce(topic, 0, record_batch([b"b"], base_timestamp=1000000)))
PYEOF

$CLICKHOUSE_CLIENT -q "
    SELECT 'ts_datetime', value, toUnixTimestamp(timestamp) FROM ts_datetime ORDER BY value;
    SELECT 'ts_datetime64_0', value, toUnixTimestamp64Milli(timestamp) FROM ts_datetime64_0 ORDER BY value;
    SELECT 'ts_datetime64_3', value, toUnixTimestamp64Milli(timestamp) FROM ts_datetime64_3 ORDER BY value;
"
