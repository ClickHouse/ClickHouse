#!/usr/bin/env bash
# `clickhouse-client` parses inline `VALUES`, `FROM INFILE` and external data itself and evaluates the subqueries in
# it. The client does not spill to disk: such a subquery runs while it does not reach a spill threshold, and fails with
# `NOT_IMPLEMENTED` once it has to spill.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Under `make_distributed_plan = 1` the client logs its fallback to local execution at Information on stderr.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --log-level warning"

$CLICKHOUSE_CLIENT <<'EOF'
SET async_insert = 0;
SET send_table_structure_on_insert_with_inline_data = 1;
SET execute_exists_as_scalar_subquery = 1;
SET max_bytes_ratio_before_external_sort = 0, max_bytes_ratio_before_external_group_by = 0, max_bytes_ratio_before_external_set = 0;
SET max_bytes_ratio_before_external_distinct = 0, max_bytes_ratio_before_external_limit_by = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 0;

DROP TABLE IF EXISTS t_client_values_spill;
CREATE TABLE t_client_values_spill (n UInt8, x UInt64) ENGINE = Memory;

-- Spill thresholds that the data does not reach.
SET max_bytes_before_external_sort = 1000000000, max_bytes_before_external_group_by = 1000000000;
SET max_bytes_before_external_distinct = 1000000000, max_bytes_before_external_limit_by = 1000000000;
SET max_bytes_before_external_set = 1000000000;
INSERT INTO t_client_values_spill VALUES (1, (SELECT number FROM numbers(10) ORDER BY number DESC LIMIT 1));
INSERT INTO t_client_values_spill VALUES (2, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(100))));
INSERT INTO t_client_values_spill VALUES (3, (SELECT count() FROM (SELECT number % 7 AS k FROM numbers(100) LIMIT 2 BY k)));
INSERT INTO t_client_values_spill VALUES (4, (SELECT count() FROM numbers(100) WHERE number IN (SELECT number * 3 FROM numbers(10))));
INSERT INTO t_client_values_spill VALUES (5, (SELECT count() FROM (SELECT number % 7 AS k, count() FROM numbers(100) GROUP BY k)));
INSERT INTO t_client_values_spill VALUES (6, (SELECT count() FROM numbers(1000) AS a JOIN numbers(500) AS b ON a.number = b.number SETTINGS join_algorithm = 'partial_merge'));
INSERT INTO t_client_values_spill VALUES (7, (SELECT count() FROM numbers(1000) AS a JOIN numbers(600) AS b ON a.number = b.number SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 1000000000));
INSERT INTO t_client_values_spill VALUES (8, (SELECT count() FROM numbers(10) AS a CROSS JOIN numbers(100) AS b SETTINGS max_rows_in_join = 100000));

-- Spill thresholds that the data reaches. Each subquery differs from the ones above, whose scalar results the client
-- context keeps.
SET max_block_size = 3;
INSERT INTO t_client_values_spill VALUES (0, (SELECT number FROM numbers(11) ORDER BY number DESC LIMIT 1 SETTINGS max_bytes_before_external_sort = 1)); -- { clientError NOT_IMPLEMENTED }
SET max_bytes_before_external_sort = 1;
INSERT INTO t_client_values_spill VALUES (0, (SELECT number FROM numbers(12) ORDER BY number DESC LIMIT 1)); -- { clientError NOT_IMPLEMENTED }
INSERT INTO t_client_values_spill VALUES (0, EXISTS (SELECT x FROM values('x UInt8', 3, 1, 2) ORDER BY x)); -- { clientError NOT_IMPLEMENTED }
INSERT INTO t_client_values_spill VALUES (0, (SELECT x FROM format(Values, 'x UInt64', '((SELECT number FROM numbers(13) ORDER BY number DESC LIMIT 1))'))); -- { clientError NOT_IMPLEMENTED }
SET max_bytes_before_external_distinct = 1;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(101)))); -- { clientError NOT_IMPLEMENTED }
SET max_bytes_before_external_limit_by = 1;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM (SELECT number % 7 AS k FROM numbers(101) LIMIT 2 BY k))); -- { clientError NOT_IMPLEMENTED }
SET max_bytes_before_external_set = 1;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM numbers(101) WHERE number IN (SELECT number * 3 FROM numbers(10)))); -- { clientError NOT_IMPLEMENTED }
-- The aggregation spills only once its tracked memory exceeds the threshold, hence the larger input in one thread.
SET max_bytes_before_external_group_by = 1, min_bytes_before_external_group_by = 0;
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 1, max_block_size = 65536;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM (SELECT number % 100000 AS k, count() FROM numbers(1000000) GROUP BY k))); -- { clientError NOT_IMPLEMENTED }
SET join_algorithm = 'hash', max_rows_in_join = 10;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM numbers(11) AS a CROSS JOIN numbers(100) AS b)); -- { clientError NOT_IMPLEMENTED }
SET max_rows_in_join = 0, max_bytes_in_join = 0;
-- A partial merge join goes to disk at `default_max_bytes_in_join` when `max_rows_in_join` and `max_bytes_in_join` are not set.
SET join_algorithm = 'partial_merge', default_max_bytes_in_join = 1000;
INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM numbers(1001) AS a JOIN numbers(500) AS b ON a.number = b.number)); -- { clientError NOT_IMPLEMENTED }
EOF

# Only the ratio, which applies under a client memory limit.
$CLICKHOUSE_CLIENT --async_insert 0 --send_table_structure_on_insert_with_inline_data 1 --max_memory_usage_in_client 10000000000 \
    --max_bytes_before_external_distinct 0 --max_bytes_ratio_before_external_distinct 0.5 \
    --query "INSERT INTO t_client_values_spill VALUES (9, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(100))))"

# A hash join that has to spill also logs the failed bucket to stderr.
$CLICKHOUSE_CLIENT --async_insert 0 --send_table_structure_on_insert_with_inline_data 1 --join_algorithm hash \
    --max_bytes_before_external_join 1000 --max_bytes_ratio_before_external_join 0 \
    --query "INSERT INTO t_client_values_spill VALUES (0, (SELECT count() FROM numbers(1000) AS a JOIN numbers(5000) AS b ON a.number = b.number))" \
    2>&1 | grep -o -m1 'NOT_IMPLEMENTED'

SPILL_SORT=(--max_bytes_before_external_sort 1 --max_bytes_ratio_before_external_sort 0 --max_block_size 3)
DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.values"
echo "(0, (SELECT number FROM numbers(10) ORDER BY number DESC LIMIT 1))" > "$DATA_FILE"
$CLICKHOUSE_CLIENT --async_insert 0 "${SPILL_SORT[@]}" \
    --query "INSERT INTO t_client_values_spill FROM INFILE '$DATA_FILE' FORMAT Values" 2>&1 \
    | grep -o -m1 'Cannot write temporary data of `sort` to disk: the client does not spill to disk'

# External data, as a table and as a scalar.
echo "((SELECT number FROM numbers(10) ORDER BY number DESC LIMIT 1))" > "$DATA_FILE"
$CLICKHOUSE_CLIENT "${SPILL_SORT[@]}" --query "SELECT x FROM ext" \
    --external --file "$DATA_FILE" --name ext --structure 'x UInt64' --format Values 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
$CLICKHOUSE_CLIENT "${SPILL_SORT[@]}" --query "SELECT __getScalar('ext')" \
    --external --scalar --file "$DATA_FILE" --name ext --structure 'x UInt64' --format Values 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
rm -f "$DATA_FILE"

$CLICKHOUSE_CLIENT --query "SELECT n, x FROM t_client_values_spill ORDER BY n; DROP TABLE t_client_values_spill;"
