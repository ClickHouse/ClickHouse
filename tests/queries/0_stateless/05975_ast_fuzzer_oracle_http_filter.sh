#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the oracles.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# Over HTTP, `?filter=` adds a filter that is kept on the context of the query, not in the `filter` setting, and
# every query of the request gets it as a `WHERE`. The fixture probes (materialized column) and the oracle queries
# over the fuzzed query (TLP WHERE) must not get it: with `filter=0` every probe would read no rows and say nothing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_http_filter (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_http_filter SELECT number, toString(number % 7) FROM numbers(100);
"

# The materialized-column probe reads one row, and the TLP WHERE partitions over t_http_filter read rows.
# The first two columns are 1 if such queries read rows, and the last one is 1 if none of them read nothing.
probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT
            countIf(probe AND result_rows > 0) > 0,
            countIf(partitions AND result_rows > 0) > 0,
            countIf(probe AND result_rows = 0) = 0
        FROM
        (
            SELECT startsWith(query, 'SELECT countIf(m != a * 2 + b)') AS probe,
                has(tables, currentDatabase() || '.t_http_filter') AND query LIKE '%isNull(%' AS partitions,
                result_rows
            FROM system.query_log
            WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()
        )"
}

url="${CLICKHOUSE_URL}&filter=0&ast_fuzzer_runs=1&ast_fuzzer_oracle=1&ast_fuzzer_oracles=MaterializedColumn,TLPWhere"
mismatches=0
for _ in $(seq 1 10)
do
    for _ in $(seq 1 100)
    do
        ${CLICKHOUSE_CURL} -sS "$url" -d "SELECT x, s FROM t_http_filter WHERE x % 3 = 1"
    done > "${CLICKHOUSE_TMP}/05975_responses.txt" 2>&1
    mismatches=$((mismatches + $(grep -c 'oracle mismatch' "${CLICKHOUSE_TMP}/05975_responses.txt")))
    [[ $(probes) == "1	1	1" ]] && break
done
rm -f "${CLICKHOUSE_TMP}/05975_responses.txt"

# The query_log entries of a request are written after its HTTP response (https://github.com/ClickHouse/ClickHouse/issues/84364):
# wait for them for up to 30 seconds.
for _ in $(seq 1 30)
do
    probes_result=$(probes)
    [[ $probes_result == "1	1	1" ]] && break
    sleep 1
done

echo "oracle mismatches: $mismatches"
echo "probes read rows: $probes_result"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP TABLE t_http_filter;
"
