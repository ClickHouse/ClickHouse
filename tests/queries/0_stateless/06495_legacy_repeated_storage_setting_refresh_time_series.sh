#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Older versions accepted a setting repeated in the definition of a `MergeTree` engine, and the last occurrence is in effect.
# A refreshable materialized view targeting a `TimeSeries` table replays the inner engines of the target, and keeps the effective value.
$CLICKHOUSE_LOCAL --path "$dir" -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.ts ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree SETTINGS min_bytes_for_wide_part = 2;
"
metadata="$dir/metadata/d/ts.sql"
sed -i "s/min_bytes_for_wide_part = 2/min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2/" "$metadata"
grep -qF "min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2" "$metadata" || exit 1

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
SET allow_experimental_time_series_table = 1;
USE d;

CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR TO ts EMPTY AS SELECT * FROM ts WHERE 0 SETTINGS allow_experimental_time_series_table = 1;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT 'refresh succeeded';
SELECT extractAll(create_table_query, 'min_bytes_for_wide_part = \\d+') FROM system.tables WHERE database = 'd' AND name = 'ts';

DROP VIEW mv;
DROP TABLE ts;
DROP DATABASE d;
SQL

rm -rf "$dir"
