#!/usr/bin/env bash
# Tags: no-fasttest
# depends on libpq

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A MaterializedPostgreSQL table reads the table named `<uuid>_nested`, whatever its columns are.
# `_sign` and `_version` are found by name, and a read throws when one of them is missing.
# The server refuses a full-definition `ATTACH`, so the test runs in clickhouse-local.

DB="${CLICKHOUSE_DATABASE}_1"
UUID_A=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_D=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
UUID_C=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
ENGINE="ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'x', 'y', 'u', 'p') ORDER BY key"

$CLICKHOUSE_LOCAL -nm -q "
SET enable_materialized_postgresql_table = 1, ignore_drop_queries_probability = 0;
DROP DATABASE IF EXISTS $DB;
CREATE DATABASE $DB ENGINE = Atomic;

CREATE TABLE $DB.\`${UUID_A}_nested\` (x String) ENGINE = MergeTree ORDER BY tuple();
ATTACH TABLE $DB.a UUID '$UUID_A' (key Int32, value Int32) $ENGINE;
SELECT * FROM $DB.a; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
SELECT * FROM merge('$DB', '^a\$'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
SELECT * FROM merge('$DB', '^a\$') FINAL; -- { serverError NO_SUCH_COLUMN_IN_TABLE }

CREATE TABLE $DB.\`${UUID_D}_nested\` (key Int32, value Int32, _sign Int8) ENGINE = ReplacingMergeTree ORDER BY key;
INSERT INTO $DB.\`${UUID_D}_nested\` VALUES (1, 10, 1), (2, 20, 1);
ATTACH TABLE $DB.d UUID '$UUID_D' (key Int32, value Int32) $ENGINE;
SELECT * FROM merge('$DB', '^d\$') FINAL; -- { serverError NO_SUCH_COLUMN_IN_TABLE }

CREATE TABLE $DB.\`${UUID_C}_nested\` (_sign Int8, _version UInt64, key Int32, value Int32) ENGINE = ReplacingMergeTree(_version) ORDER BY key;
INSERT INTO $DB.\`${UUID_C}_nested\` VALUES (1, 1, 1, 10), (1, 1, 2, 20), (-1, 2, 2, 20);
ATTACH TABLE $DB.c UUID '$UUID_C' (key Int32, value Int32) $ENGINE;
SELECT key, value FROM $DB.c ORDER BY key;

DROP DATABASE $DB;
"
