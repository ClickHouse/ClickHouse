#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
# Tag no-replicated-database: the test detaches a table and alters its inner table, in an `Atomic` database of its own.

# A PromQL query can group the samples by `id` only if every time series has one identifier. It's not so after the DEFAULT
# of `id` was altered in the inner tags table: the rows inserted before the ALTER keep their identifiers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_time_series_table 1"
db="$CLICKHOUSE_DATABASE_1"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS $db;
    CREATE DATABASE $db ENGINE = Atomic;
"

# Whether the query groups the samples by `id`.
flag="
    SELECT 'groups by id:', max(explain ILIKE '%timeSeriesIdToGroup(tuple(%')
    FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery($db.ts, 'sum by (a) (rate(m[20s]))', 110));
"

# The second query never groups by `id`, because its selector has no exact metric name.
check="
    $flag
    SELECT tags, value FROM prometheusQuery($db.ts, 'sum by (a) (rate(m[20s]))', 110);
    SELECT tags, value FROM prometheusQuery($db.ts, 'sum by (a) (rate({__name__=~\"m\"}[20s]))', 110);
"

insert_first="INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('a', '1'), [(toDateTime64(100, 3), 0.)]);"
insert_second="INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('a', '1'), [(toDateTime64(110, 3), 10.)]);"

function create_table()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS $db.ts SYNC;
        CREATE TABLE $db.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0 $1;
        $insert_first
    "
}

echo "-- the DEFAULT was altered between two inserts"
create_table ""
inner_tags=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '$db' AND name LIKE '.inner_id.tags.%'")
$CLICKHOUSE_CLIENT -q "
    SELECT 'before ALTER';
    $flag
    SELECT tags, value FROM prometheusQuery($db.ts, 'sum by (a) (last_over_time(m[20s]))', 110);

    -- \`ts\` is detached, so that the test doesn't depend on whether the ALTER is allowed for a loaded table.
    DETACH TABLE $db.ts SYNC;
    ALTER TABLE $db.\`$inner_tags\` MODIFY COLUMN id Tuple(UInt64, UUID)
        DEFAULT tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags, 'changed')));
    ATTACH TABLE $db.ts;
    $insert_second

    SELECT 'after ALTER', uniqExact(id) FROM $db.\`$inner_tags\`;
    $check
"

echo "-- the DEFAULT was not altered"
for id in "" "TAGS INNER COLUMNS (id UInt64 DEFAULT cityHash64(tags))" "TAGS INNER COLUMNS (id LowCardinality(UUID))"
do
    create_table "$id"
    $CLICKHOUSE_CLIENT -q "
        $insert_second
        SELECT 'before DETACH', '${id:-generated DEFAULT}';
        $check
        DETACH TABLE $db.ts SYNC;
        ATTACH TABLE $db.ts;
        SELECT 'after ATTACH';
        $check
    "
done

$CLICKHOUSE_CLIENT -q "DROP DATABASE $db"
