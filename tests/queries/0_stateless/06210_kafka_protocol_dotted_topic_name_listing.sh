#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`): a table with a dot in its name, `a.b`, in the database of topics
# (`kafka_protocol.database`, `default`) is listed as the topic `a.b` only while no database `a` is visible:
# otherwise the topic name `a.b` means the table `b` in the database `a`, and the listed name would refer to another table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX_DATABASE="${CLICKHOUSE_DATABASE}_prefix"
TOPIC="${PREFIX_DATABASE}.b"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS ${PREFIX_DATABASE};
    DROP TABLE IF EXISTS default.\`${TOPIC}\`;
    CREATE TABLE default.\`${TOPIC}\` (value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

is_listed()
{
    PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${TOPIC}" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port, topic = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    print(topic in client.list_topics())
EOF
}

echo "Without the database"
is_listed

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${PREFIX_DATABASE};
    CREATE TABLE ${PREFIX_DATABASE}.b (value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

echo "With the database"
is_listed

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE ${PREFIX_DATABASE};
    DROP TABLE default.\`${TOPIC}\`;
"
