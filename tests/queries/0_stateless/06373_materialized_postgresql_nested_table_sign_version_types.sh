#!/usr/bin/env bash
# Tags: no-fasttest
# depends on libpq

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A MaterializedPostgreSQL table declares `_sign Int8` and `_version UInt64`.
# A read throws when the nested table has these columns with other types.
# The server refuses a full-definition `ATTACH`, so the test runs in clickhouse-local.

DB="${CLICKHOUSE_DATABASE}_1"
UUID_S=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_V=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_C=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
ENGINE="ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'x', 'y', 'u', 'p') ORDER BY key"

$CLICKHOUSE_LOCAL -nm -q "
SET enable_materialized_postgresql_table = 1, ignore_drop_queries_probability = 0;
DROP DATABASE IF EXISTS $DB;
CREATE DATABASE $DB ENGINE = Atomic;

CREATE TABLE $DB.\`${UUID_S}_nested\` (key Int32, value Int32, _sign Int64, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_S}_nested\` VALUES (1, 10, 1, 1), (2, 20, -1, 2);
ATTACH TABLE $DB.s UUID '$UUID_S' (key Int32, value Int32) $ENGINE;
SELECT key, _sign FROM $DB.s ORDER BY key; -- { serverError TYPE_MISMATCH }
SELECT sum(_sign) FROM $DB.s; -- { serverError TYPE_MISMATCH }
SELECT * FROM merge('$DB', '^s\$'); -- { serverError TYPE_MISMATCH }

CREATE TABLE $DB.\`${UUID_V}_nested\` (key Int32, value Int32, _sign Int8, _version UInt32) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_V}_nested\` VALUES (1, 10, 1, 1), (2, 20, 1, 2);
ATTACH TABLE $DB.v UUID '$UUID_V' (key Int32, value Int32) $ENGINE;
SELECT key, _version FROM $DB.v ORDER BY key; -- { serverError TYPE_MISMATCH }
SELECT * FROM $DB.v; -- { serverError TYPE_MISMATCH }
SELECT * FROM merge('$DB', '^v\$') FINAL; -- { serverError TYPE_MISMATCH }

CREATE TABLE $DB.\`${UUID_C}_nested\` (key Int32, value Int32, _sign Int8 MATERIALIZED 1, _version UInt64 MATERIALIZED 1) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_C}_nested\` (key, value, _sign, _version) SETTINGS insert_allow_materialized_columns = 1 VALUES (1, 10, 1, 1), (2, 20, -1, 2);
ATTACH TABLE $DB.c UUID '$UUID_C' (key Int32, value Int32) $ENGINE;
SELECT key, _sign, toTypeName(_sign) FROM $DB.c ORDER BY key;
SELECT sum(_sign), arraySort(groupArray(_sign)) FROM $DB.c;

DROP DATABASE $DB;
"
