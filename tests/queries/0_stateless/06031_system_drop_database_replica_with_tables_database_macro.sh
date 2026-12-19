#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-parallel
# Tag no-fasttest: creates a `Replicated` database.
# Tag no-replicated-database: the test creates its own `Replicated` databases.
# Tag no-parallel: `SYSTEM DROP DATABASE REPLICA ... FROM ZKPATH` inspects the metadata of all databases of the server.

# `SYSTEM DROP DATABASE REPLICA ... FROM ZKPATH ... WITH TABLES` looks for a detached database with the same path.
# The `{database}` and `{uuid}` macros in the path of other databases must be expanded for each of them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_MACRO="${CLICKHOUSE_DATABASE}_macro"
DB_UUID="${CLICKHOUSE_DATABASE}_uuid"
UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
ZK_PATH="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/06031"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS $DB_MACRO SYNC;
    DROP DATABASE IF EXISTS $DB_UUID SYNC;
    CREATE DATABASE $DB_MACRO ENGINE = Replicated('$ZK_PATH/{database}', 's1', 'r1');
    CREATE DATABASE $DB_UUID UUID '$UUID' ENGINE = Replicated('$ZK_PATH/{uuid}', 's1', 'r1');
"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r2' FROM SHARD 's1' FROM ZKPATH '$ZK_PATH/other' WITH TABLES" 2>&1 | grep -Fq "Database metadata keeper path does not exists" && echo 1

$CLICKHOUSE_CLIENT -q "DETACH DATABASE $DB_MACRO"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE $DB_UUID"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$ZK_PATH/$DB_MACRO' WITH TABLES" 2>&1 | grep -Fq "There is a detached database" && echo 1
$CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$ZK_PATH/$UUID' WITH TABLES" 2>&1 | grep -Fq "There is a detached database" && echo 1

$CLICKHOUSE_CLIENT -q "ATTACH DATABASE $DB_MACRO"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE $DB_UUID"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE $DB_MACRO SYNC;
    DROP DATABASE $DB_UUID SYNC;
"
