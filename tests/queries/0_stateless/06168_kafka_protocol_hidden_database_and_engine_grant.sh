#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - a topic name `database.table` does not reveal the existence of a database on which the user has no grants:
#   the request fails in the same way whether the database exists or not;
# - `CreateTopics` with `validate_only` checks the `TABLE ENGINE` grant (`table_engines_require_grant` is enabled in tests)
#   as the real creation does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="user_${CLICKHOUSE_DATABASE}"
HIDDEN_DATABASE="${CLICKHOUSE_DATABASE}_hidden"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${USER_NAME};
    CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'password';
    GRANT SHOW TABLES ON default.* TO ${USER_NAME};
    GRANT SELECT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME};
    CREATE TABLE topic (value String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO topic VALUES ('a');
    DROP DATABASE IF EXISTS ${HIDDEN_DATABASE};
    CREATE DATABASE ${HIDDEN_DATABASE};
"

fetch_error()
{
    PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${USER_NAME}" "$1" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port, user, topic = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]

with Client(host, port, user, "password") as client:
    print(client.fetch(topic, 0, 0)[0])
EOF
}

echo "A table in a database with grants"
fetch_error "${CLICKHOUSE_DATABASE}.topic"

echo "A database without grants"
with_database=$(fetch_error "${HIDDEN_DATABASE}.topic")
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${HIDDEN_DATABASE}"
without_database=$(fetch_error "${HIDDEN_DATABASE}.topic")
echo "the same error: $([ "$with_database" = "$without_database" ] && echo 1 || echo "0 ($with_database, $without_database)")"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" "${USER_NAME}" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port, database, user = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]

TOPIC_AUTHORIZATION_FAILED = 29

with Client(host, port, user, "password") as client:
    print("CreateTopics with validate_only without the TABLE ENGINE grant")
    print(client.create_topic(f"{database}.new_topic", validate_only=True)[0] == TOPIC_AUTHORIZATION_FAILED)
EOF

$CLICKHOUSE_CLIENT -q "GRANT TABLE ENGINE ON MergeTree TO ${USER_NAME}"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" "${USER_NAME}" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port, database, user = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]

with Client(host, port, user, "password") as client:
    print("CreateTopics with validate_only with the TABLE ENGINE grant")
    print(client.create_topic(f"{database}.new_topic", validate_only=True)[0])
EOF

$CLICKHOUSE_CLIENT -q "DROP USER ${USER_NAME}"
