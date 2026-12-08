-- `clickhouse-client` parses inline `VALUES` itself and evaluates a scalar subquery there. The client has no
-- temporary data storage, so the sort of such a subquery runs in memory even with `max_bytes_before_external_sort` set,
-- and still merges all of its input blocks.
SET async_insert = 0;
SET send_table_structure_on_insert_with_inline_data = 1;
SET max_bytes_before_external_sort = 1;
SET max_bytes_ratio_before_external_sort = 0;
SET max_block_size = 3;
SET execute_exists_as_scalar_subquery = 1;

DROP TABLE IF EXISTS t_client_values_external_sort;
CREATE TABLE t_client_values_external_sort (x UInt8) ENGINE = Memory;
INSERT INTO t_client_values_external_sort VALUES ((SELECT number * 7 % 10 AS y FROM numbers(10) ORDER BY y DESC LIMIT 1));
INSERT INTO t_client_values_external_sort VALUES (EXISTS (SELECT x FROM values('x UInt8', 3, 1, 2) ORDER BY x));
SELECT x FROM t_client_values_external_sort ORDER BY x;
DROP TABLE t_client_values_external_sort;
