-- `clickhouse-client` parses inline `VALUES` itself and evaluates a scalar subquery there. The client has no temporary data
-- storage, so the operators that can spill run such a subquery in memory.
SET async_insert = 0;
SET send_table_structure_on_insert_with_inline_data = 1;

DROP TABLE IF EXISTS t_client_values_spill;
CREATE TABLE t_client_values_spill (n UInt8, x UInt64) ENGINE = Memory;

SET max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0;
INSERT INTO t_client_values_spill VALUES (1, (SELECT count() FROM (SELECT DISTINCT number % 7 FROM numbers(100))));

SET max_bytes_before_external_limit_by = 1, max_bytes_ratio_before_external_limit_by = 0;
INSERT INTO t_client_values_spill VALUES (2, (SELECT count() FROM (SELECT number % 7 AS k FROM numbers(100) LIMIT 2 BY k)));

SET max_bytes_before_external_set = 1, max_bytes_ratio_before_external_set = 0;
INSERT INTO t_client_values_spill VALUES (3, (SELECT count() FROM numbers(100) WHERE number IN (SELECT number * 3 FROM numbers(10))));

-- The aggregation spills only once its tracked memory exceeds the threshold, hence the larger input in one thread.
SET max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 0;
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 1;
INSERT INTO t_client_values_spill VALUES (4, (SELECT count() FROM (SELECT number % 100000 AS k, count() FROM numbers(1000000) GROUP BY k)));

SET join_algorithm = 'partial_merge', max_rows_in_join = 10;
INSERT INTO t_client_values_spill VALUES (5, (SELECT count() FROM numbers(100) AS a JOIN numbers(50) AS b ON a.number = b.number));

SELECT n, x FROM t_client_values_spill ORDER BY n;
DROP TABLE t_client_values_spill;
