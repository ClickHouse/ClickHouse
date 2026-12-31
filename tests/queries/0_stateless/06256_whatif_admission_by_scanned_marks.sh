#!/usr/bin/env bash
# Tags: no-parallel-replicas, no-replicated-database, no-distributed-plan
# Tag no-distributed-plan: the initial query does not count the rows of its tasks, so the wait for `read_rows > 0` in `system.processes` never ends, https://github.com/ClickHouse/ClickHouse/issues/138312

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# EXPLAIN WHATIF takes its slot of max_concurrent_queries of the table once the marks that its scans read reach
# min_marks_to_honor_max_concurrent_queries, as a read does: with the only slot taken, a scan of 1000 marks is refused,
# a scan of 100 marks runs. Of table s, the first part is read from the base table and the second one from the projection:
# each half takes the slot by its own marks, and here only the read from the projection can have enough of them

CLIENT="${CLICKHOUSE_CLIENT} --max_rows_to_read 0 --use_query_condition_cache 0 --enable_parallel_replicas 0
    --optimize_use_projections 1 --optimize_use_implicit_projections 0 --prefer_optimize_projection 0 --force_optimize_projection 0"

${CLIENT} -m -q "
CREATE TABLE t (a UInt64, b UInt64, v UInt64, INDEX ib b TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0,
    max_concurrent_queries = 1, min_marks_to_honor_max_concurrent_queries = 500;
INSERT INTO t SELECT number, intDiv(number, 100), number % 1000 FROM numbers(100000);

CREATE TABLE s (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0,
    max_concurrent_queries = 1, min_marks_to_honor_max_concurrent_queries = 20;
SYSTEM STOP MERGES s;
INSERT INTO s SELECT number, number % 100 FROM numbers(200);
ALTER TABLE s ADD PROJECTION p (SELECT * ORDER BY b);
INSERT INTO s SELECT number, number % 100 FROM numbers(10000);
"

holder_id="holder_06256_${CLICKHOUSE_DATABASE}_$RANDOM"
${CLIENT} --query_id "${holder_id}" -q "SELECT sum(a + sleepEachRow(0.01)) FROM (SELECT a FROM t UNION ALL SELECT a FROM s) SETTINGS max_threads = 1, max_block_size = 100" > /dev/null 2>&1 &

# the holder has the slots of both tables once it reads
for _ in $(seq 1 600); do
    [ "$(${CLIENT} -q "SELECT count() FROM system.processes WHERE query_id = '${holder_id}' AND read_rows > 0")" = "1" ] && break
    sleep 0.1
done

${CLIENT} -m -q "
CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b, v ORDER BY v);
EXPLAIN WHATIF SELECT count() FROM t WHERE b < 100 AND v = 42;
" 2>&1 | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES'

${CLIENT} -m -q "
CREATE HYPOTHETICAL INDEX iv ON t (v) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(trim(explain), ' / \\\\d+\$', '') FROM (EXPLAIN WHATIF SELECT count() FROM t WHERE b < 100 AND v = 42)
WHERE match(trim(explain), '^(empirical_status|sampled_marks):');
"

${CLIENT} -m -q "
CREATE HYPOTHETICAL INDEX i ON s (a) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT * FROM s WHERE b < 50;
" 2>&1 | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES'

${CLIENT} -m -q "
CREATE HYPOTHETICAL INDEX i ON s (a) TYPE minmax GRANULARITY 1;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM s WHERE b = 42) WHERE match(trim(explain), '^(marks|reason):');
"

${CLICKHOUSE_CLIENT} -q "KILL QUERY WHERE query_id = '${holder_id}' SYNC FORMAT Null"
wait
${CLICKHOUSE_CLIENT} -q "DROP TABLE t; DROP TABLE s"
