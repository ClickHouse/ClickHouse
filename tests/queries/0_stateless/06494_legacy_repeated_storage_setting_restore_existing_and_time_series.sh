#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Older versions accepted a setting repeated in the definition of a `MergeTree` engine, and the last occurrence is in effect.
# 1. `RESTORE` into the existing table from its own backup: the definitions match.
# 2. The inner engines of a `TimeSeries` table: `RESTORE` and `CREATE TABLE ... AS` keep the effective value.
$CLICKHOUSE_LOCAL --path "$dir" -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_wide_part = 2;
    INSERT INTO d.t VALUES (42);
    CREATE TABLE d.ts ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree SETTINGS min_bytes_for_wide_part = 2;
"
for table in t ts; do
    metadata="$dir/metadata/d/$table.sql"
    sed -i "s/min_bytes_for_wide_part = 2/min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2/" "$metadata"
    grep -qF "min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2" "$metadata" || exit 1
done

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
SET allow_experimental_time_series_table = 1;
USE d;

BACKUP TABLE t TO Memory('legacy') FORMAT Null;
TRUNCATE TABLE t;
RESTORE TABLE t FROM Memory('legacy') FORMAT Null;
SELECT * FROM t;

BACKUP TABLE ts TO Memory('legacy_ts') SETTINGS structure_only = 1 FORMAT Null;
RESTORE TABLE ts AS restored FROM Memory('legacy_ts') FORMAT Null;
SELECT extractAll(create_table_query, 'min_bytes_for_wide_part = \\d+') FROM system.tables WHERE database = 'd' AND name = 'restored';

CREATE TABLE copied AS ts;
SELECT extractAll(create_table_query, 'min_bytes_for_wide_part = \\d+') FROM system.tables WHERE database = 'd' AND name = 'copied';

DROP TABLE copied;
DROP TABLE restored;
DROP TABLE ts;
DROP TABLE t;
DROP DATABASE d;
SQL

rm -rf "$dir"
