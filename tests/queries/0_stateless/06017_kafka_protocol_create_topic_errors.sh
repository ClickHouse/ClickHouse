#!/usr/bin/env bash

# `CreateTopics` of the Kafka-compatible interface (`kafka_port`) replies `TOPIC_ALREADY_EXISTS` only if the table exists:
# an invalid topic name is reported as `INVALID_TOPIC_EXCEPTION`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE not_a_topic (x UInt64) ENGINE = Memory;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

INVALID_TOPIC_EXCEPTION = 17
TOPIC_ALREADY_EXISTS = 36

with Client(host, port) as client:
    print("too long name:", client.create_topic("x" * 250)[0] == INVALID_TOPIC_EXCEPTION)
    print("empty name:", client.create_topic("")[0] == INVALID_TOPIC_EXCEPTION)
    print("existing topic:", client.create_topic(f"{database}.topic")[0] == TOPIC_ALREADY_EXISTS)
    print("existing table that is not a topic:", client.create_topic(f"{database}.not_a_topic")[0] == TOPIC_ALREADY_EXISTS)
    print("new topic:", client.create_topic(f"{database}.new_topic")[0])
    print("new topic again:", client.create_topic(f"{database}.new_topic")[0] == TOPIC_ALREADY_EXISTS)
PYEOF

$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
