#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# Tag justification:
#   no-fasttest: needs the PostgreSQL database engine, which is built only with libpqxx.
#   no-parallel: the database created here points at an unreachable host and the `Alias` table resolves into it;
#     both are visible to every concurrent scan of `system.tables` and `system.columns`.
# Tag no-random-detach: a `PostgreSQL` table with an unreachable server cannot be attached back
#   (`POSTGRESQL_CONNECTION_FAILURE`)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.columns` must not resolve a table the user may not list: an `Alias` resolves its target, here in a
# `PostgreSQL` database at an unreachable host, and that failure used to fail the whole scan for such a user.
# The emulated `pg_attribute` of the PostgreSQL protocol reads `system.columns`, so a `postgresql()` read of
# this very server failed the same way.

TARGET_DB="${CLICKHOUSE_DATABASE}_target"
USER_NAME="user_${CLICKHOUSE_DATABASE}"
PG_HOST="localhost:${CLICKHOUSE_PORT_POSTGRESQL}"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER_NAME}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${TARGET_DB}"

# An `Alias` is created against an existing table; the database it points into is then replaced.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${TARGET_DB}"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${TARGET_DB}.t (x UInt8) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE a ENGINE = Alias('${TARGET_DB}', 't')"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${TARGET_DB} SYNC"
$CLICKHOUSE_CLIENT --postgresql_connection_attempt_timeout=1 --postgresql_connection_pool_retries=1 -q \
    "CREATE DATABASE ${TARGET_DB} ENGINE = PostgreSQL('127.0.0.1:1', 'db', 'user', 'password')"

$CLICKHOUSE_CLIENT -q "CREATE TABLE visible (y UInt8) ENGINE = MergeTree ORDER BY y"
$CLICKHOUSE_CLIENT -q "INSERT INTO visible VALUES (1)"
$CLICKHOUSE_CLIENT -q "CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'pgpass'"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.visible TO ${USER_NAME}"

echo "--- system.columns"
$CLICKHOUSE_CLIENT --user "${USER_NAME}" --password pgpass -q \
    "SELECT table, name FROM system.columns WHERE database = '${CLICKHOUSE_DATABASE}' ORDER BY table, name"

echo "--- postgresql() through this server"
$CLICKHOUSE_CLIENT -q \
    "SELECT * FROM postgresql('${PG_HOST}', '${CLICKHOUSE_DATABASE}', 'visible', '${USER_NAME}', 'pgpass')"

$CLICKHOUSE_CLIENT -q "DROP USER ${USER_NAME}"
$CLICKHOUSE_CLIENT -q "DROP TABLE a"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${TARGET_DB}"
