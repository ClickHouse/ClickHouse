#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - rejects a record batch shorter than its fixed header before computing its checksum;
# - rejects `CreateTopics` with a replication factor other than 1 or with replica assignments, which it cannot honor;
# - serializes a column `value` of type `FixedString` in a format, because it does not keep the trailing zero bytes of a raw message;
# - orders the commits of offsets of a partition, even if they are made in the same microsecond.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE fixed (value FixedString(4)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import struct
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

CORRUPT_MESSAGE = 2
INVALID_REPLICATION_FACTOR = 38
INVALID_REPLICA_ASSIGNMENT = 39

with Client(host, port) as client:
    topic = f"{database}.topic"
    for batch_length in [0, 8, 9, 48]:
        print(f"batch of {batch_length} bytes:", client.produce(topic, 0, struct.pack(">qi", 0, batch_length) + b"\x00" * batch_length) == CORRUPT_MESSAGE)
    print("nothing written:", client.fetch(topic, 0, 0)[2])
    print("full batch:", client.produce(topic, 0, record_batch([b"a"])))

    print("replication factor 3:", client.create_topic(f"{database}.rf3", replication_factor=3)[0] == INVALID_REPLICATION_FACTOR)
    print("replica assignments:", client.create_topic(f"{database}.assigned", num_partitions=-1, assignments=[(0, [1]), (1, [1])])[0] == INVALID_REPLICA_ASSIGNMENT)
    print("replication factor 1:", client.create_topic(f"{database}.rf1", replication_factor=1)[0])
    print("default replication factor:", client.create_topic(f"{database}.rf_default")[0])

    fixed = f"{database}.fixed"
    print("fixed string, message in the format:", client.produce(fixed, 0, record_batch([b'{"value":"abcd"}'])))
    print("fixed string, read:", [record[1] for batch in client.fetch(fixed, 0, 0)[2] for record in batch])

    for offset in range(1, 21):
        client.offset_commit(f"{database}_group", topic, 0, offset)
PYEOF

$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
$CLICKHOUSE_CLIENT -q "
    SELECT count() = uniqExact(commit_time), argMax(committed_offset, commit_time)
    FROM default.__consumer_offsets WHERE group_id = '${CLICKHOUSE_DATABASE}_group'
"
