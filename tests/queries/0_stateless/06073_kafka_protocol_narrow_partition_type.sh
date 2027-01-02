#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`) does not advertise more partitions than the type of the partition column
# can represent, whatever the `CHECK` constraint says: a record produced into such a partition would be written into another one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE u8 (partition UInt8, value Nullable(String), CONSTRAINT c CHECK partition < 300)
    ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE i8 (partition Int8, value Nullable(String), CONSTRAINT c CHECK partition < 300)
    ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

UNKNOWN_TOPIC_OR_PARTITION = 3

with Client(host, port) as client:
    for table, last, first_invalid in [("u8", 255, 256), ("i8", 127, 128)]:
        topic = f"{database}.{table}"
        print(f"{table}, partition {last}:", client.produce(topic, last, record_batch([b"x"])))
        print(f"{table}, partition {first_invalid}:", client.produce(topic, first_invalid, record_batch([b"y"])) == UNKNOWN_TOPIC_OR_PARTITION)
PYEOF

$CLICKHOUSE_CLIENT -q "SELECT 'u8', partition, value FROM u8; SELECT 'i8', partition, value FROM i8"
