#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - a `Metadata` response lists every topic once, even if the request repeats it, and a request for more than 100000
#   partitions in total closes the connection instead of building a huge response;
# - a version (`commit_time`) of the committed offsets of a group far in the future fails the commits of this group
#   instead of overflowing the counter of the versions, and does not affect the commits of other groups.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

for i in $(seq 0 10); do
    echo "CREATE TABLE wide_${i} (partition UInt32, value Nullable(String), CONSTRAINT c CHECK partition < 10000)
        ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;"
done | $CLICKHOUSE_CLIENT

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, array, string

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]


def metadata(client, topics):
    """Returns the list of (error, topic, number of partitions)."""
    response = client.request(3, 1, array([string(topic) for topic in topics]))
    for _ in range(response.int32()):  # brokers
        response.int32()  # node id
        response.string()  # host
        response.int32()  # port
        response.string()  # rack
    response.int32()  # controller id
    res = []
    for _ in range(response.int32()):
        error = response.int16()
        name = response.string()
        response.int8()  # is internal
        num_partitions = response.int32()
        for _ in range(num_partitions):
            response.int16()  # error
            response.int32()  # partition
            response.int32()  # leader
            for _ in range(response.int32()):  # replicas
                response.int32()
            for _ in range(response.int32()):  # in-sync replicas
                response.int32()
        res.append((error, name == f"{database}.wide_0", num_partitions))
    return res


with Client(host, port) as client:
    print("repeated topic:", metadata(client, [f"{database}.wide_0"] * 16))
    print("10 topics, partitions:", sum(num_partitions for _, _, num_partitions in metadata(client, [f"{database}.wide_{i}" for i in range(10)])))

with Client(host, port) as client:
    try:
        metadata(client, [f"{database}.wide_{i}" for i in range(11)])
        print("11 topics: response")
    except ConnectionError:
        print("11 topics: connection closed")

with Client(host, port) as client:
    print("other group, first commit:", client.offset_commit(f"{database}_other", "topic", 0, 1))
PYEOF

$CLICKHOUSE_CLIENT -q "
    INSERT INTO default.__consumer_offsets (group_id, topic, partition, committed_offset, metadata, commit_time)
    VALUES ('${CLICKHOUSE_DATABASE}_boundary', 'topic', 0, 0, '', fromUnixTimestamp64Micro(toInt64(9223372036854775806)));
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF' 2>&1
import sys

from kafka_protocol_client import Client

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

UNKNOWN_SERVER_ERROR = -1

with Client(host, port) as client:
    print("boundary group, commit 1:", client.offset_commit(f"{database}_boundary", "topic", 0, 1) == UNKNOWN_SERVER_ERROR)
    print("boundary group, commit 2:", client.offset_commit(f"{database}_boundary", "topic", 0, 2) == UNKNOWN_SERVER_ERROR)
    print("other group, second commit:", client.offset_commit(f"{database}_other", "topic", 0, 2))
PYEOF

$CLICKHOUSE_CLIENT -q "
    SELECT group_id = '${CLICKHOUSE_DATABASE}_boundary' ? 'boundary' : 'other', argMax(committed_offset, commit_time),
        max(commit_time) < now64(6) + INTERVAL 1 DAY
    FROM default.__consumer_offsets
    WHERE group_id IN ('${CLICKHOUSE_DATABASE}_boundary', '${CLICKHOUSE_DATABASE}_other')
    GROUP BY group_id ORDER BY group_id;
"
