-- A named tuple key compared with an unnamed tuple constant: the `FixedString` element is unchanged, only the number is widened,
-- so the primary key is used.
DROP TABLE IF EXISTS t_named_key;
CREATE TABLE t_named_key (k Tuple(s FixedString(2), n UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_named_key SELECT tuple('a', number) FROM numbers(10000);
SELECT count() FROM t_named_key WHERE k = tuple(toFixedString('a', 2), toUInt8(1)) SETTINGS force_primary_key = 1;
SELECT count() FROM t_named_key WHERE k = tuple('a', toUInt8(1));
DROP TABLE t_named_key;

-- `isNotDistinctFrom` over nullable tuples does not copy a large later element for the rows that the `FixedString`
-- element leaves undecided.
DROP TABLE IF EXISTS t_null_safe;
CREATE TABLE t_null_safe (l Nullable(Tuple(FixedString(1), String)), r Nullable(Tuple(String, String))) ENGINE = Memory;
INSERT INTO t_null_safe
SELECT tuple(toFixedString(if(number = 0, 'b', 'a'), 1), concat(toString(number), repeat('x', 1000000))), tuple('a', '')
FROM numbers(60) SETTINGS max_memory_usage = 1000000000, max_block_size = 60;
SELECT countIf(isNotDistinctFrom(l, r)), countIf(isDistinctFrom(l, r)) FROM t_null_safe SETTINGS max_memory_usage = 50000000, max_block_size = 60;
DROP TABLE t_null_safe;

-- `groupConcat` under the `OrDefault`, `OrNull` and `Distinct` combinators keeps the order of a sparse column.
DROP TABLE IF EXISTS t_sparse;
CREATE TABLE t_sparse (id UInt32, s String) ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.0;
INSERT INTO t_sparse VALUES (1, 'a'), (2, ''), (3, 'b');
SELECT
    groupConcatOrDefault('|', 2)(s), groupConcatOrDefault('|', 2)(materialize(s)),
    groupConcatOrNull('|')(s), groupConcatOrNull('|')(materialize(s)),
    groupConcatDistinct('|')(s), groupConcatDistinct('|')(materialize(s))
FROM t_sparse SETTINGS max_threads = 1, enable_parallel_replicas = 0, force_primary_key_reverse_order = 0;
DROP TABLE t_sparse;
