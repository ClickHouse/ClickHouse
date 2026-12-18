-- A function that can throw must skip values left unreferenced by a join or filter.
-- A hash join should retain only the referenced values of its build side.
SET enable_lazy_columns_replication = 1, max_threads = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, enable_join_runtime_filters = 0;
SET query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_big;

-- `IN` casts to the type of the set. The join removes the row containing 'abc'.
SELECT sum(l.a IN (SELECT [toUInt8(1)])) FROM (SELECT number AS k, if(number = 0, ['abc'], ['1']) AS a FROM numbers(2)) AS l
INNER JOIN (SELECT 1 AS k FROM numbers(2)) AS r ON l.k = r.k;

-- The filter removes the only row whose arrays have different sizes.
CREATE TABLE t (k Array(String), v Array(String), arr Array(UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (['a', 'b'], ['1', '2'], [1, 2, 3]), (['a'], ['1', '2'], [7]), (['c'], ['3'], [4, 5]);
SELECT count(), sum(length(mapFromArrays(k, v))) FROM t ARRAY JOIN arr AS x WHERE x != 7;

-- A constant `NULL` subscript produces a constant result, even when the array uses indexes.
SELECT x, arrayElement(k, CAST(NULL, 'Nullable(UInt8)')), arrayElement(k, 1) FROM t ARRAY JOIN arr AS x ORDER BY x;

-- Only 20 of the 10000 payloads survive, each twice. Keeping all the original strings in the hash table
-- would exceed `max_bytes_in_join`.
CREATE TABLE t_big (k UInt64, s String) ENGINE = Memory;
INSERT INTO t_big SELECT number % 1000, leftPad(toString(number), 1024, 'p') FROM numbers(10000);
SELECT count(), sum(length(r.s))
FROM numbers(1000) AS l
INNER JOIN (SELECT k, s FROM t_big ARRAY JOIN range(4) AS a WHERE (k + a % 2) % 1000 = 0) AS r ON l.number = r.k
SETTINGS max_block_size = 65536, max_bytes_in_join = 5000000;

DROP TABLE t;
DROP TABLE t_big;
