#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# An async insert reaching a UNIQUE KEY table runs synchronously on every route.
# Red if queued: the flush writes the inserts of the same keys as one block, which a UNIQUE KEY rejects.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1 --allow_experimental_time_series_table 1"
ASYNC=(--async_insert 1 --wait_for_async_insert 0 --async_insert_use_adaptive_busy_timeout 0 --async_insert_busy_timeout_max_ms 600000)
DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv"

for t in uk_values uk_native uk_select uk_view_target; do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $t (id UInt32, client UInt32) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)"
done
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE uk_view_source (id UInt32, client UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW uk_view TO uk_view_target AS SELECT * FROM uk_view_source;
    CREATE TABLE uk_ts ENGINE = TimeSeries;
    CREATE TABLE uk_ts_target (id String) ENGINE = MergeTree ORDER BY id UNIQUE KEY id;
"
# A view on an inner target of `TimeSeries`, which the insert reaches through a nested `INSERT`.
samples=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner_id.samples.%'")
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW uk_ts_view TO uk_ts_target AS SELECT toString(id) AS id FROM \`$samples\`"

for c in 1 2 3; do
    $CLICKHOUSE_CLIENT "${ASYNC[@]}" -q "INSERT INTO uk_values VALUES (1, $c) (2, $c)"
    printf '1\t%s\n2\t%s\n' "$c" "$c" > "$DATA"
    $CLICKHOUSE_CLIENT "${ASYNC[@]}" -q "INSERT INTO uk_native FROM INFILE '$DATA' FORMAT TSV"
    $CLICKHOUSE_CLIENT "${ASYNC[@]}" -q "INSERT INTO uk_select SELECT number + 1, $c FROM numbers(2)"
    $CLICKHOUSE_CLIENT "${ASYNC[@]}" -q "INSERT INTO uk_view_source VALUES (1, $c) (2, $c)"
    # The same series in a different samples bucket each time.
    $CLICKHOUSE_CLIENT "${ASYNC[@]}" -q "INSERT INTO uk_ts (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(1724112000 + $c * 3601, 3), 1.5)])"
done
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE uk_values, uk_native, uk_select, uk_view_source, uk_ts"

for t in uk_values uk_native uk_select uk_view_target uk_ts_target; do
    $CLICKHOUSE_CLIENT -q "SELECT _table, count(), uniqExact(id) FROM $t GROUP BY _table"
done

rm -f "$DATA"

# Red if a user without INSERT learns from the debug log that the insert reaches a UNIQUE KEY: with no grants,
# with SHOW TABLES on a source whose view target is hidden, and with INSERT on an `Alias` whose target is hidden.
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
$CLICKHOUSE_CLIENT -q "CREATE TABLE uk_alias ENGINE = Alias('uk_values')"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT -q "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.uk_view_source TO $user"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.uk_alias TO $user"
CLICKHOUSE_CLIENT_WITH_LOG=$(echo "${CLICKHOUSE_CLIENT}" | sed 's/'"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"'/--send_logs_level=debug/g')
for t in uk_values uk_view_source uk_alias; do
    $CLICKHOUSE_CLIENT_WITH_LOG --user "$user" "${ASYNC[@]}" -q "INSERT INTO $t VALUES (1, 0)" 2>&1 \
        | grep -o -e 'ACCESS_DENIED' -e 'UNIQUE KEY' | sort -u
done
$CLICKHOUSE_CLIENT -q "DROP USER $user"
