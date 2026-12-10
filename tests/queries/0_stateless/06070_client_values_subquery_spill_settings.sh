#!/usr/bin/env bash
# `clickhouse-client` parses inline `VALUES`, `FROM INFILE` and external data itself and evaluates a scalar subquery
# there. The client has no temporary data storage, so it evaluates such a subquery without spilling, whatever the spill
# settings are.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT <<'EOF'
SET async_insert = 0;
SET send_table_structure_on_insert_with_inline_data = 1;
SET execute_exists_as_scalar_subquery = 1;

DROP TABLE IF EXISTS t_client_values_spill;
CREATE TABLE t_client_values_spill (n UInt8, x UInt64) ENGINE = Memory;

-- Spill settings in the subquery's own `SETTINGS`.
INSERT INTO t_client_values_spill VALUES (1, (SELECT number * 7 % 10 AS y FROM numbers(10) ORDER BY y DESC LIMIT 1 SETTINGS max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, max_block_size = 3));
INSERT INTO t_client_values_spill VALUES (2, (SELECT count() FROM numbers(1000) AS a JOIN numbers(500) AS b ON a.number = b.number SETTINGS join_algorithm = 'partial_merge', default_max_bytes_in_join = 1000));

SET max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0;
INSERT INTO t_client_values_spill VALUES (3, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(100))));

SET max_bytes_before_external_limit_by = 1, max_bytes_ratio_before_external_limit_by = 0;
INSERT INTO t_client_values_spill VALUES (4, (SELECT count() FROM (SELECT number % 7 AS k FROM numbers(100) LIMIT 2 BY k)));

SET max_bytes_before_external_set = 1, max_bytes_ratio_before_external_set = 0;
INSERT INTO t_client_values_spill VALUES (5, (SELECT count() FROM numbers(100) WHERE number IN (SELECT number * 3 FROM numbers(10))));

-- The aggregation spills only once its tracked memory exceeds the threshold, hence the larger input in one thread.
SET max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 0;
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 1;
INSERT INTO t_client_values_spill VALUES (6, (SELECT count() FROM (SELECT number % 100000 AS k, count() FROM numbers(1000000) GROUP BY k)));

-- A partial merge join goes to disk at `default_max_bytes_in_join`, which the client lifts. `max_rows_in_join` and
-- `max_bytes_in_join` stay hard caps of every join in the client, also of a partial merge join, which cannot go to disk there.
SET join_algorithm = 'partial_merge', default_max_bytes_in_join = 1000;
INSERT INTO t_client_values_spill VALUES (7, (SELECT count() FROM numbers(1000) AS a JOIN numbers(400) AS b ON a.number = b.number));
SET max_rows_in_join = 10;
INSERT INTO t_client_values_spill VALUES (8, (SELECT count() FROM numbers(100) AS a JOIN numbers(50) AS b ON a.number = b.number)); -- { clientError SET_SIZE_LIMIT_EXCEEDED }
SET max_rows_in_join = 0, max_bytes_in_join = 1000;
INSERT INTO t_client_values_spill VALUES (8, (SELECT count() FROM numbers(1000) AS a JOIN numbers(500) AS b ON a.number = b.number)); -- { clientError SET_SIZE_LIMIT_EXCEEDED }
SET join_algorithm = 'hash';
INSERT INTO t_client_values_spill VALUES (8, (SELECT count() FROM numbers(1000) AS a JOIN numbers(600) AS b ON a.number = b.number)); -- { clientError SET_SIZE_LIMIT_EXCEEDED }
SET max_bytes_in_join = 0;
INSERT INTO t_client_values_spill VALUES (8, (SELECT count() FROM numbers(1000) AS a JOIN numbers(700) AS b ON a.number = b.number SETTINGS max_rows_in_join = 10)); -- { clientError SET_SIZE_LIMIT_EXCEEDED }
INSERT INTO t_client_values_spill VALUES (9, (SELECT count() FROM numbers(1000) AS a JOIN numbers(800) AS b ON a.number = b.number));

-- Several blocks, so that the sort has to merge them.
SET max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, max_block_size = 3;
INSERT INTO t_client_values_spill VALUES (10, (SELECT number * 7 % 10 AS y FROM numbers(10) ORDER BY y DESC LIMIT 1));
INSERT INTO t_client_values_spill VALUES (11, EXISTS (SELECT x FROM values('x UInt8', 3, 1, 2) ORDER BY x));
EOF

# Only the ratio, which applies under a client memory limit.
$CLICKHOUSE_CLIENT --async_insert 0 --send_table_structure_on_insert_with_inline_data 1 --max_memory_usage_in_client 10000000000 \
    --max_bytes_before_external_distinct 0 --max_bytes_ratio_before_external_distinct 0.5 \
    --query "INSERT INTO t_client_values_spill VALUES (12, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(100))))"

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.values"
echo "(13, (SELECT number * 7 % 10 AS y FROM numbers(10) ORDER BY y DESC LIMIT 1))" > "$DATA_FILE"
$CLICKHOUSE_CLIENT --async_insert 0 --max_bytes_before_external_sort 1 --max_bytes_ratio_before_external_sort 0 --max_block_size 3 \
    --query "INSERT INTO t_client_values_spill FROM INFILE '$DATA_FILE' FORMAT Values"

# External data, as a table and as a scalar.
echo "((SELECT number * 7 % 10 AS y FROM numbers(10) ORDER BY y DESC LIMIT 1))" > "$DATA_FILE"
SPILL_SORT=(--max_bytes_before_external_sort 1 --max_bytes_ratio_before_external_sort 0 --max_block_size 3)
$CLICKHOUSE_CLIENT "${SPILL_SORT[@]}" --query "SELECT 14, x FROM ext" \
    --external --file "$DATA_FILE" --name ext --structure 'x UInt64' --format Values
$CLICKHOUSE_CLIENT "${SPILL_SORT[@]}" --query "SELECT 15, __getScalar('ext')" \
    --external --scalar --file "$DATA_FILE" --name ext --structure 'x UInt64' --format Values
rm -f "$DATA_FILE"

$CLICKHOUSE_CLIENT --query "SELECT n, x FROM t_client_values_spill ORDER BY n; DROP TABLE t_client_values_spill;"
