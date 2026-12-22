#!/usr/bin/env bash

# `EXCHANGE TABLES` renames a table that a running query holds. The query must still apply the row policies of the
# name it found the table by, also when the table is a view that the analyzer inlines, or the source table of the
# `mergeTreeProjection` and `mergeTreeIndex` table functions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

READER="reader_${CLICKHOUSE_DATABASE}"
PAUSE="(SELECT sum(sleepEachRow(1)) FROM numbers(4) SETTINGS max_block_size = 1)"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS v, v_copy"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t, t_copy, src"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_view ON ${CLICKHOUSE_DATABASE}.v"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_table ON ${CLICKHOUSE_DATABASE}.t"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${READER}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE src (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO src SELECT if(number % 2, 'A', 'B'), number FROM numbers(1000);

CREATE VIEW v SQL SECURITY INVOKER AS SELECT * FROM src;
CREATE VIEW v_copy SQL SECURITY INVOKER AS SELECT * FROM src;

CREATE TABLE t (tenant_id String, v UInt64, PROJECTION p (SELECT * ORDER BY v)) ENGINE = MergeTree ORDER BY v;
INSERT INTO t SELECT * FROM src;
CREATE TABLE t_copy AS t;
INSERT INTO t_copy SELECT * FROM src;

CREATE USER ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${READER};
CREATE ROW POLICY p_view ON ${CLICKHOUSE_DATABASE}.v FOR SELECT USING tenant_id = 'B' TO ${READER};
CREATE ROW POLICY p_table ON ${CLICKHOUSE_DATABASE}.t FOR SELECT USING tenant_id = 'B' TO ${READER};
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

echo "Inlined view, EXCHANGE TABLES of the view during the query"
start_reader "${CLICKHOUSE_DATABASE}_view" "SELECT countIf(tenant_id = 'A'), count() FROM (SELECT ${PAUSE} AS pause) AS q CROSS JOIN v SETTINGS analyzer_inline_views = 1"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES v AND v_copy"
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_view.out"

echo "mergeTreeProjection, EXCHANGE TABLES of the source table during the query"
start_reader "${CLICKHOUSE_DATABASE}_projection" "SELECT countIf(tenant_id = 'A'), count(), ${PAUSE} FROM mergeTreeProjection(currentDatabase(), 't', 'p')"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES t AND t_copy"
wait
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_projection.out"

# The index of a table with a row policy cannot be read. The name `t` has the policy before and after the exchange.
echo "mergeTreeIndex, EXCHANGE TABLES of the source table during the query"
start_reader "${CLICKHOUSE_DATABASE}_index" "SELECT v, ${PAUSE} FROM mergeTreeIndex(currentDatabase(), 't')"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES t AND t_copy"
wait
grep -o -m1 "ACCESS_DENIED" "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_index.out" || cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_index.out"
