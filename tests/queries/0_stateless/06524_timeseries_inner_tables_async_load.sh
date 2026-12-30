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

# An external target ignores its inner UUID, so only `db.ts` must be started up after its tags table.
# External targets need version 9 or older.
read -r tags_uuid tags_name <<< "$($CLICKHOUSE_LOCAL --path "$dir" -q "
    SELECT uuid, name FROM system.tables WHERE database = 'db' AND name LIKE '.inner_id.tags.%'")"

$CLICKHOUSE_LOCAL --path "$dir" -q "
    SET enable_time_series_table = 1;
    CREATE TABLE db.my_tags AS db.\`$tags_name\`;
    CREATE TABLE db.a ENGINE = TimeSeries SETTINGS version = 9 TAGS db.my_tags TAGS INNER UUID '$tags_uuid';"

$CLICKHOUSE_LOCAL --path "$dir" -q "
    SELECT count() FROM system.tables WHERE database = 'db' FORMAT Null;
    SELECT job FROM system.asynchronous_loader
    WHERE job LIKE 'startup table db.%'
        AND has(dependencies, (SELECT job_id FROM system.asynchronous_loader WHERE job LIKE 'startup table db..inner_id.tags.%'))
    ORDER BY job"

rm -rf "$dir"
