#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: uses a persistent clickhouse-local path.

# A view stored before a temporary table was rejected in `REFRESH DEPENDS ON` may keep a bare dependency.
# A short `ATTACH` of it still works in a session that has a temporary table of the same name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOCAL_PATH="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$LOCAL_PATH"
mkdir -p "$LOCAL_PATH"
trap 'rm -rf "$LOCAL_PATH"' EXIT

$CLICKHOUSE_LOCAL --path "$LOCAL_PATH" -q "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (a UInt64) ENGINE = Memory;
    CREATE TABLE d.dst (a UInt64) ENGINE = Memory;
    CREATE MATERIALIZED VIEW d.mv REFRESH EVERY 1 YEAR DEPENDS ON d.t TO d.dst AS SELECT a FROM d.t;
    DETACH TABLE d.mv PERMANENTLY;
"

# Make the stored dependency bare, as an older server stored it.
metadata=$(find "$LOCAL_PATH" -name 'mv.sql')
sed -i -e 's/DEPENDS ON d\.t /DEPENDS ON t /' "$metadata"
grep -c 'DEPENDS ON t ' "$metadata"

$CLICKHOUSE_LOCAL --path "$LOCAL_PATH" -q "
    CREATE TEMPORARY TABLE t (a UInt64) ENGINE = Memory;
    ATTACH TABLE d.mv;
    SELECT name FROM system.tables WHERE database = 'd' AND name = 'mv';
"
