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

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB} SYNC"
