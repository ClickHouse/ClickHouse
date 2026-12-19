-- The alternative (analyzer-rewritten) form of a key must not be used when the key contains `tuple`:
-- with `enable_named_columns_in_function_tuple` it names the elements after its arguments, and a
-- rewrite (`if(1, x, x)` to `x`) changes them, so `toJSONString` of it emits another value.

SET use_query_condition_cache = 0;
SET enable_named_columns_in_function_tuple = 1;

DROP TABLE IF EXISTS t_named_tuple_pk;
DROP TABLE IF EXISTS t_named_tuple_part;
DROP TABLE IF EXISTS t_named_tuple_idx;

CREATE TABLE t_named_tuple_pk (x UInt64)
ENGINE = MergeTree ORDER BY toJSONString(tuple(if(1, x, x)))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_named_tuple_pk SELECT number FROM numbers(100);

SELECT count() FROM t_named_tuple_pk WHERE toJSONString(tuple(x)) = '{"x":99}';
SELECT count() FROM t_named_tuple_pk WHERE toJSONString(tuple(x)) = '{"x":99}' SETTINGS use_primary_key = 0;

CREATE TABLE t_named_tuple_part (x UInt64)
ENGINE = MergeTree PARTITION BY toJSONString(tuple(if(1, x, x))) ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_named_tuple_part SELECT number FROM numbers(100);

SELECT count() FROM t_named_tuple_part WHERE toJSONString(tuple(x)) = '{"x":99}';
SELECT count() FROM t_named_tuple_part WHERE toJSONString(tuple(x)) = '{"x":99}' SETTINGS use_partition_pruning = 0;

CREATE TABLE t_named_tuple_idx (x UInt64, INDEX i toJSONString(tuple(if(1, x, x))) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_named_tuple_idx SELECT number FROM numbers(100);

SELECT count() FROM t_named_tuple_idx WHERE toJSONString(tuple(x)) = '{"x":99}';
SELECT count() FROM t_named_tuple_idx WHERE toJSONString(tuple(x)) = '{"x":99}' SETTINGS use_skip_indexes = 0;

DROP TABLE t_named_tuple_pk;
DROP TABLE t_named_tuple_part;
DROP TABLE t_named_tuple_idx;
