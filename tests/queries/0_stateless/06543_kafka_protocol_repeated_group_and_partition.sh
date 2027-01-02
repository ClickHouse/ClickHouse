#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`): a `DescribeGroups` request that repeats a group and an `OffsetFetch`
# request that repeats a topic or a partition get every group and every partition once in the response, so that a small
# request cannot make the response contain the stored metadata many times.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import struct
import sys

from kafka_protocol_client import Client, array, string

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]
group = f"{database}_repeated"
metadata = b"x" * 65536

with Client(host, port) as client:
    error, _, _, member = client.join_group(group, protocols=[("range", metadata)])
    print("join:", error)

    request = client.request(15, 0, array([string(group)] * 16 + [string(f"{database}_other")]))
    described = []
    for _ in range(request.int32()):
        error = request.int16()
        group_id = request.string()
        request.string()  # state
        request.string()  # protocol type
        request.string()  # protocol name
        num_members = request.int32()
        for _ in range(num_members):
            request.string()  # member id
            request.string()  # client id
            request.string()  # client host
            assert request.bytes() == metadata
            request.bytes()  # assignment
        described.append((error, group_id == group, num_members))
    print("describe:", described, "response size below metadata * 2:", len(request.data) < 2 * len(metadata))

    print("leave:", client.leave_group(group, member))

    print("commit:", client.offset_commit(group, "topic", 0, 10), client.offset_commit(group, "topic", 1, 20))

    topics = [string("topic") + array([struct.pack(">i", 0)] * 8 + [struct.pack(">i", 1)])] * 4
    topics.append(string("other") + array([struct.pack(">i", 0)] * 2))
    response = client.request(9, 1, string(group) + array(topics))
    fetched = []
    for _ in range(response.int32()):
        name = response.string()
        for _ in range(response.int32()):
            partition = response.int32()
            offset = response.int64()
            response.string()  # metadata
            response.int16()  # error
            fetched.append((name, partition, offset))
    print("offset fetch:", fetched)
PYEOF
