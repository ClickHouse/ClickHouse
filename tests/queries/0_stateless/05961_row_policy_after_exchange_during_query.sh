#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel-replicas
# no-replicated-database: a `Replicated` database refuses a refreshable materialized view without `APPEND` over a non-replicated table.
# no-parallel-replicas: parallel replicas identify a read by the current name of the table, which the exchange changes during the query.

# `EXCHANGE TABLES`, e.g. by a refresh of a refreshable materialized view, renames a table that a running query holds.
# The query must still apply the row policies of the name it resolved the table by.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DEFINER="definer_${CLICKHOUSE_DATABASE}"
READER="reader_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS view_with_pause"
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS store_mv"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS store, store_copy, src"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_definer, p_reader ON ${CLICKHOUSE_DATABASE}.store"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS over_src, over_src_copy, no_tenant"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_over_src ON ${CLICKHOUSE_DATABASE}.over_src"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${DEFINER}, ${READER}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE src (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY tenant_id;
INSERT INTO src SELECT if(number % 2, 'A', 'B'), number FROM numbers(1000);
CREATE TABLE store (tenant_id String, v UInt64) ENGINE = ReplacingMergeTree ORDER BY (tenant_id, v);
CREATE TABLE store_copy AS store;
INSERT INTO store_copy SELECT * FROM src;
CREATE MATERIALIZED VIEW store_mv REFRESH EVERY 1 HOUR TO store AS SELECT * FROM src;
SYSTEM WAIT VIEW store_mv;

CREATE USER ${DEFINER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.store TO ${DEFINER};
CREATE ROW POLICY p_definer ON ${CLICKHOUSE_DATABASE}.store FOR SELECT USING tenant_id = 'B' TO ${DEFINER};

CREATE USER ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.store TO ${READER};
CREATE ROW POLICY p_reader ON ${CLICKHOUSE_DATABASE}.store FOR SELECT USING tenant_id = 'B' TO ${READER};

CREATE VIEW view_with_pause DEFINER = ${DEFINER} SQL SECURITY DEFINER AS
    SELECT *, (SELECT sum(sleepEachRow(1)) FROM numbers(4) SETTINGS max_block_size = 1) AS pause FROM store FINAL;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.view_with_pause TO ${READER};
"

# Starts the query as the reader and returns when it is inside the pause, or when it ended or did not get there in time.
function start_reader()
{
    local query_id="$1"
    local query="$2"
    $CLICKHOUSE_CLIENT --user "${READER}" --query_id "${query_id}" -q "${query}" > "${CLICKHOUSE_TMP}/${query_id}.out" 2>&1 &
    local reader_pid=$!
    for _ in {1..600}
    do
        if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${query_id}' AND ProfileEvents['SleepFunctionCalls'] > 0") == 1 ]]
        then
            return
        fi
        if ! kill -0 "${reader_pid}" 2>/dev/null
        then
            echo "The reader ended before the pause"
            return
        fi
        sleep 0.1
    done
    echo "The reader did not reach the pause"
}

echo "SQL SECURITY DEFINER view, refresh of the materialized view during the query"
start_reader "${CLICKHOUSE_DATABASE}_view" "SELECT countIf(tenant_id = 'A'), count() FROM view_with_pause"
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW store_mv; SYSTEM WAIT VIEW store_mv;"
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_view.out"

echo "Direct read, EXCHANGE TABLES during the query"
start_reader "${CLICKHOUSE_DATABASE}_direct" "SELECT countIf(tenant_id = 'A'), count(), (SELECT sum(sleepEachRow(1)) FROM numbers(4) SETTINGS max_block_size = 1) FROM store"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES store AND store_copy"
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_direct.out"

echo "Read after the rename"
$CLICKHOUSE_CLIENT --user "${READER}" -q "SELECT countIf(tenant_id = 'A'), count() FROM store"

# `count()` reads the only column of the `Merge` table to count rows, and the row policy reads its values.
echo "Merge table, EXCHANGE TABLES during the query"
$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE no_tenant (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO no_tenant SELECT number FROM numbers(100);
CREATE TABLE over_src (tenant_id String) ENGINE = Merge(currentDatabase(), '^(src|no_tenant)\$');
CREATE TABLE over_src_copy AS over_src;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${READER};
CREATE ROW POLICY p_over_src ON ${CLICKHOUSE_DATABASE}.over_src FOR SELECT USING tenant_id = 'B' TO ${READER};
"
start_reader "${CLICKHOUSE_DATABASE}_merge" "SELECT count(), (SELECT sum(sleepEachRow(1)) FROM numbers(4) SETTINGS max_block_size = 1) FROM over_src"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES over_src AND over_src_copy"
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_merge.out"
