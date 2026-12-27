#!/usr/bin/env bash
# Tags: no-fasttest
# depends on libpq

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A read of a MaterializedPostgreSQL table throws when a requested column resolves
# to another column or another type in its nested table.

DB="${CLICKHOUSE_DATABASE}_1"
UUID_A=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_B=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_C=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_D=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_E=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_F=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_G=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_H=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_I=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
ENGINE="ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'x', 'y', 'u', 'p') ORDER BY key"

$CLICKHOUSE_CLIENT -nm -q "
SET enable_materialized_postgresql_table = 1, ignore_drop_queries_probability = 0;
DROP DATABASE IF EXISTS $DB;
CREATE DATABASE $DB ENGINE = Atomic;

CREATE TABLE $DB.\`${UUID_A}_nested\` (key Int32, value Int64, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_A}_nested\` VALUES (1, 10, 1, 1), (2, -20, 1, 2);
ATTACH TABLE $DB.a UUID '$UUID_A' (key Int32, value Int32) $ENGINE;
SELECT sum(value) FROM $DB.a; -- { serverError TYPE_MISMATCH }
SELECT key FROM $DB.a WHERE value > 0; -- { serverError TYPE_MISMATCH }
SELECT key FROM $DB.a PREWHERE value > 0; -- { serverError TYPE_MISMATCH }
SELECT * FROM merge('$DB', '^a\$'); -- { serverError TYPE_MISMATCH }
SELECT key FROM $DB.a ORDER BY key;

CREATE TABLE $DB.\`${UUID_B}_nested\` (key Int32, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_B}_nested\` VALUES (1, 1, 1), (2, -1, 2);
ATTACH TABLE $DB.b UUID '$UUID_B' (key Int32, _sign Int64) $ENGINE;
SELECT sum(_sign) FROM $DB.b; -- { serverError TYPE_MISMATCH }
SELECT key FROM $DB.b ORDER BY key;

CREATE TABLE $DB.\`${UUID_C}_nested\` (key Int32, t Tuple(a Int64, b Int32), _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_C}_nested\` VALUES (1, (10, 100), 1, 1), (2, (-20, 200), 1, 2);
ATTACH TABLE $DB.c UUID '$UUID_C' (key Int32, t Tuple(a Int32, b Int32)) $ENGINE;
SELECT t.a FROM $DB.c; -- { serverError TYPE_MISMATCH }
SELECT t FROM $DB.c; -- { serverError TYPE_MISMATCH }
SELECT t.b FROM $DB.c ORDER BY key;

CREATE TABLE $DB.\`${UUID_E}_nested\` (key Int32, v Variant(Int64, String), \`v.Int64\` Nullable(Int64), _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_E}_nested\` VALUES (1, 1::Int64, 100, 1, 1), (2, 2::Int64, 200, 1, 2);
ATTACH TABLE $DB.e UUID '$UUID_E' (key Int32, v Variant(Int64, String)) $ENGINE;
SELECT v.Int64 FROM $DB.e; -- { serverError TYPE_MISMATCH }
SELECT v FROM $DB.e ORDER BY key;

CREATE TABLE $DB.\`${UUID_F}_nested\` (key Int32, t Tuple(a Int64), \`t.a\` Int64 ALIAS 999, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_F}_nested\` VALUES (1, tuple(1), 1, 1), (2, tuple(2), 1, 2);
ATTACH TABLE $DB.f UUID '$UUID_F' (key Int32, t Tuple(a Int64)) $ENGINE;
SELECT t.a FROM $DB.f ORDER BY key;
SELECT t FROM $DB.f ORDER BY key;

CREATE TABLE $DB.\`${UUID_G}_nested\` (key Int32, value DateTime('UTC'), same DateTime('Asia/Tokyo'), _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_G}_nested\` SELECT 1, toDateTime(1704067200, 'UTC'), toDateTime(1704067200, 'UTC'), 1, 1;
ATTACH TABLE $DB.g UUID '$UUID_G' (key Int32, value DateTime('Asia/Tokyo'), same DateTime('Asia/Tokyo')) $ENGINE;
SELECT count() FROM $DB.g WHERE toHour(value) = 9; -- { serverError TYPE_MISMATCH }
SELECT toHour(value) FROM $DB.g; -- { serverError TYPE_MISMATCH }
SELECT toHour(same) FROM $DB.g;

CREATE TABLE $DB.\`${UUID_H}_nested\` (key Int32, value DateTime64(3, 'UTC'), same DateTime64(3, 'Asia/Tokyo'), _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_H}_nested\` SELECT 1, toDateTime64(1704067200, 3, 'UTC'), toDateTime64(1704067200, 3, 'UTC'), 1, 1;
ATTACH TABLE $DB.h UUID '$UUID_H' (key Int32, value DateTime64(3, 'Asia/Tokyo'), same DateTime64(3, 'Asia/Tokyo')) $ENGINE;
SELECT count() FROM $DB.h WHERE toHour(value) = 9; -- { serverError TYPE_MISMATCH }
SELECT toHour(value) FROM $DB.h; -- { serverError TYPE_MISMATCH }
SELECT toHour(same) FROM $DB.h;

CREATE TABLE $DB.\`${UUID_I}_nested\` (key Int32, t Tuple(b Int64), \`t.a\` Int64 ALIAS 999, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_I}_nested\` VALUES (1, tuple(1), 1, 1);
ATTACH TABLE $DB.i UUID '$UUID_I' (key Int32, t Tuple(a Int64)) $ENGINE;
SELECT t.a FROM $DB.i; -- { serverError NO_SUCH_COLUMN_IN_TABLE }

CREATE TABLE $DB.\`${UUID_D}_nested\` (key Int32, value Int64, _sign Int8, _version UInt64) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_D}_nested\` VALUES (1, 10, 1, 1), (2, -20, 1, 2);
ATTACH TABLE $DB.d UUID '$UUID_D' (key Int32, value Int64) $ENGINE;
SELECT sum(value), toTypeName(sum(value)) FROM $DB.d;

DROP DATABASE $DB;
"
