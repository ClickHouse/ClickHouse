#!/usr/bin/env bash
# The first query of a new process runs while the tables are still being loaded. A `TimeSeries` table must be started up
# after its inner tables, otherwise such a query fails with `The Tags inner table ... doesn't exist`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"

$CLICKHOUSE_LOCAL --path "$dir" -q "
    CREATE DATABASE db ENGINE = Atomic;
    SET enable_time_series_table = 1;
    CREATE TABLE db.ts ENGINE = TimeSeries;"

$CLICKHOUSE_LOCAL --path "$dir" -q "INSERT INTO db.ts (metric_name, tags, samples) VALUES ('m', {'i': '1'}, [('2026-01-01 00:00:00', 1)])"

for _ in {1..5}; do
    $CLICKHOUSE_LOCAL --path "$dir" -q "SELECT count() FROM timeSeriesTags(db.ts)"
done

rm -rf "$dir"
