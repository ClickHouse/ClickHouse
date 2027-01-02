#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no `MaterializedMySQL` engine (it is built without MySQL)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A database which exists is attached without the setting which allows its experimental engine,
# also by `ATTACH DATABASE` with its definition: the setting is for the queries which make a new database.

DB="${CLICKHOUSE_DATABASE}_mm"
UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
DEFINITION="UUID '${UUID}' ENGINE = MaterializedMySQL('127.0.0.1:1', 'db', 'user', 'password')"

$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 1 -q "CREATE DATABASE ${DB} ${DEFINITION}"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB} ${DEFINITION}"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = '${DB}'"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = '${DB}'"

# Nor with other arguments of the engine than in its metadata.
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB} UUID '${UUID}' ENGINE = MaterializedMySQL('127.0.0.1:1', 'other_db', 'user', 'password')" 2>&1 | grep -o -m1 'UNKNOWN_DATABASE_ENGINE'
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = '${DB}'"


# Nor with other `TABLE OVERRIDE`s than in its metadata.
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB} ${DEFINITION} TABLE OVERRIDE t (TTL ts + INTERVAL 1 DAY DELETE)" 2>&1 | grep -o -m1 'UNKNOWN_DATABASE_ENGINE'
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = '${DB}'"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB} SYNC"

# But not with another engine than in its metadata: the database would be made from the definition of the query.
OTHER_UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB} UUID '${OTHER_UUID}' ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --enable_database_materialized_mysql 0 -q "ATTACH DATABASE ${DB} UUID '${OTHER_UUID}' ENGINE = MaterializedMySQL('127.0.0.1:1', 'db', 'user', 'password')" 2>&1 | grep -o -m1 'UNKNOWN_DATABASE_ENGINE'
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE ${DB} UUID '${OTHER_UUID}' ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = '${DB}'"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB} SYNC"
