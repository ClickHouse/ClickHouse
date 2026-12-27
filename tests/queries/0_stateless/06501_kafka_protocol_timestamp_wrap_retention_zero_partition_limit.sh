#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - timestamps of one batch whose difference does not fit into `Int64` are encoded with wrapping arithmetic;
# - `retention.ms` = 0 expires the records at the next merge, and a value below -1 is rejected;
# - a topic has at most 10000 partitions, both when created with `CreateTopics` and when given by a table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE timestamp_wrap (value String, timestamp DateTime64(3))
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO timestamp_wrap SELECT 'v' || toString(number), reinterpret([toInt64(9223372036854775807), toInt64(-9223372036854775808)][number + 1], 'DateTime64(3)') FROM numbers(2);

    CREATE TABLE many_partitions (partition UInt32, value Nullable(String), CONSTRAINT c CHECK partition < 1000000)
    ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE far_partition (partition UInt32, value Nullable(String))
    ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO far_partition VALUES (20000, 'x');
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

INVALID_PARTITIONS = 37
INVALID_CONFIG = 40
UNKNOWN_TOPIC_OR_PARTITION = 3

with Client(host, port) as client:
    error, _, batches, _ = client.fetch(f"{database}.timestamp_wrap", 0, 0)
    print("fetch boundary timestamps:", error, [value for batch in batches for _, value in batch])

    print("retention 0:", client.create_topic(f"{database}.retention_zero", configs={"retention.ms": "0"})[0])
    print("retention -1:", client.create_topic(f"{database}.retention_unlimited", configs={"retention.ms": "-1"})[0])
    print("retention -2 rejected:", client.create_topic(f"{database}.retention_invalid", configs={"retention.ms": "-2"})[0] == INVALID_CONFIG)

    print("10001 partitions rejected:", client.create_topic(f"{database}.too_many", num_partitions=10001)[0] == INVALID_PARTITIONS)
    print("2147483647 partitions rejected:", client.create_topic(f"{database}.too_many", num_partitions=2147483647)[0] == INVALID_PARTITIONS)
    print("10000 partitions:", client.create_topic(f"{database}.max_partitions", num_partitions=10000)[0])

    print("constraint, partition 9999:", client.produce(f"{database}.many_partitions", 9999, record_batch([b"a"])))
    print("constraint, partition 10000 rejected:", client.produce(f"{database}.many_partitions", 10000, record_batch([b"b"])) == UNKNOWN_TOPIC_OR_PARTITION)
    print("part in partition 20000 is not a topic:", client.produce(f"{database}.far_partition", 0, record_batch([b"c"])) != 0)
PYEOF

$CLICKHOUSE_CLIENT -q "
    INSERT INTO retention_zero (value, timestamp) VALUES ('old', '2020-01-01 00:00:00');
    OPTIMIZE TABLE retention_zero FINAL;
    SELECT 'retention 0 rows', count() FROM retention_zero;
    SELECT 'retention -1 has TTL', create_table_query LIKE '%TTL%' FROM system.tables WHERE database = currentDatabase() AND name = 'retention_unlimited';
    SELECT 'not created', count() FROM system.tables WHERE database = currentDatabase() AND name IN ('retention_invalid', 'too_many');
    SELECT partition, value FROM many_partitions;
"
