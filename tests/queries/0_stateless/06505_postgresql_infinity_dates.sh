#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the PostgreSQL table engine, which is built only with libpqxx

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# PostgreSQL has dates and timestamps `infinity` and `-infinity`. The table of strings stands for a PostgreSQL table with them:
# the engine is pointed at this server and gets the values as text, like from PostgreSQL.

USER_NAME="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
ENGINE="PostgreSQL('localhost:${CLICKHOUSE_PORT_POSTGRESQL}', '${CLICKHOUSE_DATABASE}', 'src', '${USER_NAME}', 'pgpass')"

$CLICKHOUSE_CLIENT -m --query "
CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'pgpass';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME};

CREATE TABLE src (id UInt8, v String, a String) ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1, '-infinity', '{-infinity,2024-02-29}'), (2, '2024-02-29', '{}'), (3, 'infinity', '{infinity}');
"

for type in Date Date32 "DateTime('UTC')" "DateTime64(0, 'UTC')" "DateTime64(6, 'UTC')" "DateTime64(9, 'UTC')"
do
    $CLICKHOUSE_CLIENT -m --query "
    CREATE TABLE pg (id UInt8, v $type, a Array($type)) ENGINE = $ENGINE;
    SELECT toTypeName(v), v, a FROM pg ORDER BY id;
    SELECT 'after 2026:', groupArray(id) FROM pg WHERE identity(v) > toDate('2026-01-01');
    DROP TABLE pg;
    "
done

$CLICKHOUSE_CLIENT --query "DROP USER ${USER_NAME}"
