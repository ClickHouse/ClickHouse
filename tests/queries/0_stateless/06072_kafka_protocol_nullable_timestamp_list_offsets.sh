#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`): `ListOffsets` by a timestamp skips the records
# with a NULL `timestamp` of a nullable column, rather than failing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value String, timestamp Nullable(DateTime64(3))) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO topic VALUES ('a', NULL), ('b', fromUnixTimestamp64Milli(1000000)), ('c', NULL), ('d', fromUnixTimestamp64Milli(2000000));
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]
topic = f"{database}.topic"

with Client(host, port) as client:
    error, start = client.list_offset(topic, 0, -2)
    print("start:", error)
    for timestamp in (0, 1000000, 1000001, 2000000, 2000001):
        error, offset = client.list_offset(topic, 0, timestamp)
        print(timestamp, error, offset - start if offset >= 0 else offset)
PYEOF
