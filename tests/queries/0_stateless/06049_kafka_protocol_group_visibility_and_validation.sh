#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - `OffsetFetch` checks the grants on the table of committed offsets;
# - `ListGroups` and `DescribeGroups` respect the row policies on the table of committed offsets;
# - a group is removed when its last member leaves;
# - `CreateTopics` with `validate_only` checks the grants as the real creation does;
# - a table with a `kafka_format` that is not a row output format is not a topic.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="user_${CLICKHOUSE_DATABASE}"
POLICY_NAME="policy_${CLICKHOUSE_DATABASE}"

# The table of committed offsets is the one that the server creates on the first commit.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE IF NOT EXISTS default.__consumer_offsets
    (group_id String, topic String, partition Int32, committed_offset Int64, metadata String, commit_time DateTime64(6))
    ENGINE = ReplacingMergeTree(commit_time) ORDER BY (group_id, topic, partition);
    DROP USER IF EXISTS ${USER_NAME};
    CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'password';
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME};
    CREATE TABLE parquet_topic (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, kafka_format = 'Parquet';
    INSERT INTO parquet_topic VALUES (1);
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" "${USER_NAME}" <<'EOF'
import struct
import sys

from kafka_protocol_client import Client, array, string

host, port, database, user = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]

INVALID_TOPIC_EXCEPTION = 17
TOPIC_AUTHORIZATION_FAILED = 29
GROUP_AUTHORIZATION_FAILED = 30


def offset_fetch(client, group, topic, partition):
    """Returns (error, offset)."""
    body = string(group) + array([string(topic) + array([struct.pack(">i", partition)])])
    response = client.request(9, 1, body)
    assert response.int32() == 1
    response.string()
    assert response.int32() == 1
    response.int32()  # partition
    offset = response.int64()
    response.string()  # metadata
    return response.int16(), offset


topic = f"{database}.topic"

with Client(host, port) as admin, Client(host, port, user, "password") as client:
    print("OffsetFetch without grants")
    print(offset_fetch(client, f"{database}_visible", topic, 0) == (GROUP_AUTHORIZATION_FAILED, -1))

    print("The group is removed after the last member leaves")
    group = f"{database}_left"
    error, generation, leader, member = admin.join_group(group)
    print("join:", error)
    print("leave:", admin.leave_group(group, member))
    print("describe:", admin.describe_group(group))
    print("list:", group in admin.list_groups()[1])

    print("CreateTopics with validate_only")
    print("without grants:", client.create_topic(f"{database}.new_topic", validate_only=True)[0] == TOPIC_AUTHORIZATION_FAILED)
    print("with grants:", admin.create_topic(f"{database}.validated_topic", validate_only=True)[0])

    print("A topic with a format that is not a row output format")
    print(admin.fetch(f"{database}.parquet_topic", 0, 0)[0] == INVALID_TOPIC_EXCEPTION)
EOF

# The other users see all rows, even if `users_without_row_policies_can_read_rows` is disabled (as in the fast test):
# the permissive policy for all users is created before the restrictive one for the test user and dropped after it.
# The permissive policy is not `TO ALL EXCEPT` the test user: the same test running concurrently creates its own
# policies on this shared table, and a permissive policy of another run would apply to the test user of this one.
$CLICKHOUSE_CLIENT -q "
    GRANT SELECT ON default.__consumer_offsets TO ${USER_NAME};
    DROP ROW POLICY IF EXISTS ${POLICY_NAME} ON default.__consumer_offsets;
    DROP ROW POLICY IF EXISTS ${POLICY_NAME}_others ON default.__consumer_offsets;
    CREATE ROW POLICY ${POLICY_NAME}_others ON default.__consumer_offsets USING 1 TO ALL;
    CREATE ROW POLICY ${POLICY_NAME} ON default.__consumer_offsets AS RESTRICTIVE USING group_id = '${CLICKHOUSE_DATABASE}_visible' TO ${USER_NAME};
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" "${USER_NAME}" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port, database, user = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]

GROUP_AUTHORIZATION_FAILED = 30

visible = f"{database}_visible"
hidden = f"{database}_hidden"

with Client(host, port) as admin, Client(host, port, user, "password") as client:
    print("Row policies on the table of committed offsets")
    members = {}
    for group in (visible, hidden):
        error, generation, leader, member = admin.join_group(group)
        sync_error = admin.sync_group(group, generation, member, assignments=[(member, b"a")])[0]
        commit_error = admin.offset_commit(group, f"{database}.topic", 0, 1, generation, member)
        print(group == visible, "join, sync, commit:", error, sync_error, commit_error)
        members[group] = member

    groups = client.list_groups()[1]
    print("list:", visible in groups, hidden in groups)
    print("describe visible:", client.describe_group(visible) == (0, "Stable", [members[visible]]))
    print("describe hidden:", client.describe_group(hidden) == (GROUP_AUTHORIZATION_FAILED, "", []))

    groups = admin.list_groups()[1]
    print("list without a row policy:", visible in groups, hidden in groups)

    for group in (visible, hidden):
        admin.leave_group(group, members[group])
EOF

$CLICKHOUSE_CLIENT -q "
    DROP ROW POLICY ${POLICY_NAME} ON default.__consumer_offsets;
    DROP ROW POLICY ${POLICY_NAME}_others ON default.__consumer_offsets;
    DROP USER ${USER_NAME};
"
