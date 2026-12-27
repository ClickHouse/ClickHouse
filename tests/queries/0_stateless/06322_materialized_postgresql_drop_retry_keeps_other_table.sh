#!/usr/bin/env bash
# Tags: no-fasttest
# depends on libpq

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A failed DROP of a MaterializedPostgreSQL table, then the same DROP again, must neither crash
# nor drop or shut down another table that took the name of its nested table in between, and must drop
# the nested table if it is still there.
# The server refuses a full-definition `ATTACH`, so the test runs in clickhouse-local.

DB="${CLICKHOUSE_DATABASE}_1"
UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
NESTED="${UUID}_nested"
UUID2=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
NESTED2="${UUID2}_nested"

$CLICKHOUSE_LOCAL -nm -q "
SET enable_materialized_postgresql_table = 1, check_referential_table_dependencies = 1, database_atomic_wait_for_drop_and_detach_synchronously = 0, ignore_drop_queries_probability = 0;
DROP DATABASE IF EXISTS $DB;
CREATE DATABASE $DB ENGINE = Atomic;
CREATE TABLE $DB.\`$NESTED\` (key Int32, value Int32, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
ATTACH TABLE $DB.a UUID '$UUID' (key Int32, value Int32) ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'x', 'y', 'u', 'p') ORDER BY key;
CREATE VIEW $DB.v AS SELECT * FROM $DB.\`$NESTED\`;
DROP TABLE $DB.a SYNC; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP VIEW $DB.v;
DROP TABLE $DB.\`$NESTED\` SYNC;
CREATE TABLE $DB.\`$NESTED\` (x String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO $DB.\`$NESTED\` VALUES ('replacement');
DROP TABLE $DB.a;
ALTER TABLE $DB.\`$NESTED\` UPDATE x = 'updated' WHERE 1 SETTINGS mutations_sync = 1;
SELECT * FROM $DB.\`$NESTED\`;
SELECT count() FROM system.tables WHERE database = '$DB' AND name = 'a';
CREATE TABLE $DB.\`$NESTED2\` (key Int32, value Int32, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
ATTACH TABLE $DB.b UUID '$UUID2' (key Int32, value Int32) ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'x', 'y', 'u', 'p') ORDER BY key;
CREATE VIEW $DB.v AS SELECT * FROM $DB.\`$NESTED2\`;
DROP TABLE $DB.b SYNC; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP VIEW $DB.v;
DROP TABLE $DB.b SYNC;
SELECT count() FROM system.tables WHERE database = '$DB' AND name IN ('b', '$NESTED2');
DROP DATABASE $DB;
"
