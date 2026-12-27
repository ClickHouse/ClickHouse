-- Tags: shard

-- The analyzer makes a list for `IN` out of a chain of comparisons. The list has to reach a shard with its type:
-- the shard names the set after the type and converts the values from it. The first shard is local, the second one is read over a connection.

SET enable_analyzer = 1, session_timezone = 'UTC', optimize_redundant_comparisons = 1;
SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;

DROP TABLE IF EXISTS t_in_list_type;
CREATE TABLE t_in_list_type
(
    u16 UInt16, u32 UInt32, u64 UInt64, i8 Int8, i16 Int16, i32 Int32, i64 Int64, n Nullable(Int32), lc LowCardinality(String),
    d Date, dt DateTime('UTC'), e Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), u UUID
)
ENGINE = MergeTree ORDER BY i32;
INSERT INTO t_in_list_type SELECT
    255 + number, 65535 + number, 4294967295 + number, -number, -128 - number, number - 1, -2147483648 - number, number, toString(number),
    toDate('2024-01-01') + number, toDateTime('2024-01-01 00:00:00', 'UTC') + number, number % 4 + 1, toUUID('00000000-0000-0000-0000-00000000000' || toString(number))
FROM numbers(6);

SELECT '-- a Date is compared with a DateTime';
SELECT d FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type) WHERE d = toDateTime('2024-01-02 00:00:00') OR d = toDateTime('2024-01-03 00:00:00') OR d = toDateTime('2024-01-04 00:00:00') ORDER BY d;

SELECT '-- chains of = and of != in an aggregate function';
SELECT countIf(i32 = 1::Int32 OR i32 = 2::Int32 OR i32 = -1::Int32), countIf(i32 != 1::Int32 AND i32 != 2::Int32 AND i32 != -1::Int32) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(d = toDate('2024-01-02') OR d = toDate('2024-01-03') OR d = toDate('2024-01-04')), countIf(d != toDate('2024-01-02') AND d != toDate('2024-01-03') AND d != toDate('2024-01-04')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(dt = toDateTime('2024-01-01 00:00:01', 'UTC') OR dt = toDateTime('2024-01-01 00:00:02', 'UTC') OR dt = toDateTime('2024-01-01 00:00:03', 'UTC')), countIf(dt != toDateTime('2024-01-01 00:00:01', 'UTC') AND dt != toDateTime('2024-01-01 00:00:02', 'UTC') AND dt != toDateTime('2024-01-01 00:00:03', 'UTC')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(e = 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR e = 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR e = 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)), countIf(e != 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND e != 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND e != 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(toString(e) = 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR toString(e) = 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR toString(e) = 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)), countIf(toString(e) != 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND toString(e) != 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND toString(e) != 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(u = toUUID('00000000-0000-0000-0000-000000000001') OR u = toUUID('00000000-0000-0000-0000-000000000002') OR u = toUUID('00000000-0000-0000-0000-000000000003')), countIf(u != toUUID('00000000-0000-0000-0000-000000000001') AND u != toUUID('00000000-0000-0000-0000-000000000002') AND u != toUUID('00000000-0000-0000-0000-000000000003')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(lc = '1'::LowCardinality(String) OR lc = '2'::LowCardinality(String) OR lc = '3'::LowCardinality(String)), countIf(lc != '1'::LowCardinality(String) AND lc != '2'::LowCardinality(String) AND lc != '3'::LowCardinality(String)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(n = 1::Nullable(Int32) OR n = 2::Nullable(Int32) OR n = 3::Nullable(Int32)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);

SELECT '-- one integer of each list is of a wider type than its literal';
SELECT countIf(u16 = 255::UInt16 OR u16 = 256::UInt16 OR u16 = 65535::UInt16), countIf(u16 != 255::UInt16 AND u16 != 256::UInt16 AND u16 != 65535::UInt16) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(u32 = 65535::UInt32 OR u32 = 65536::UInt32 OR u32 = 4294967295::UInt32), countIf(u32 != 65535::UInt32 AND u32 != 65536::UInt32 AND u32 != 4294967295::UInt32) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(u64 = 4294967295::UInt64 OR u64 = 4294967296::UInt64 OR u64 = 18446744073709551615::UInt64), countIf(u64 != 4294967295::UInt64 AND u64 != 4294967296::UInt64 AND u64 != 18446744073709551615::UInt64) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i8 = 0::Int8 OR i8 = -1::Int8 OR i8 = -128::Int8), countIf(i8 != 0::Int8 AND i8 != -1::Int8 AND i8 != -128::Int8) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i16 = -128::Int16 OR i16 = -129::Int16 OR i16 = -32768::Int16), countIf(i16 != -128::Int16 AND i16 != -129::Int16 AND i16 != -32768::Int16) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i32 = -32768::Int32 OR i32 = -32769::Int32 OR i32 = -1::Int32), countIf(i32 != -32768::Int32 AND i32 != -32769::Int32 AND i32 != -1::Int32) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i64 = -2147483648::Int64 OR i64 = -2147483649::Int64 OR i64 = -9223372036854775808::Int64), countIf(i64 != -2147483648::Int64 AND i64 != -2147483649::Int64 AND i64 != -9223372036854775808::Int64) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);

SELECT '-- a chain in a key of GROUP BY';
SELECT i32 = 1::Int32 OR i32 = 2::Int32 OR i32 = -1::Int32 AS k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type) GROUP BY k ORDER BY k;

SELECT '-- several lists for one expression';
SELECT countIf(i32 IN (1, 2, 3) AND d != '2024-01-01' AND i32 IN (2, 3, 4)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i32 IN (-1, 2, 3) AND i32 IN (-1, 3, 4)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(d IN ('2024-01-02', '2024-01-03', '2024-01-04') AND d IN ('2024-01-03', '2024-01-04', '2024-01-05')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(e IN ('a', 'b', 'c') AND e IN ('b', 'c', 'd')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);

SELECT '-- long lists';
SELECT countIf(i32 = -1::Int32 OR i32 = 0::Int32 OR i32 = 1::Int32 OR i32 = 2::Int32 OR i32 = 3::Int32 OR i32 = 4::Int32 OR i32 = 5::Int32 OR i32 = 6::Int32 OR i32 = 7::Int32 OR i32 = 8::Int32 OR i32 = 9::Int32 OR i32 = 10::Int32 OR i32 = 11::Int32 OR i32 = 12::Int32 OR i32 = 13::Int32 OR i32 = 14::Int32 OR i32 = 15::Int32 OR i32 = 16::Int32 OR i32 = 17::Int32 OR i32 = 18::Int32 OR i32 = 19::Int32 OR i32 = 20::Int32 OR i32 = 21::Int32 OR i32 = 22::Int32 OR i32 = 23::Int32 OR i32 = 24::Int32 OR i32 = 25::Int32 OR i32 = 26::Int32 OR i32 = 27::Int32 OR i32 = 28::Int32 OR i32 = 29::Int32 OR i32 = 30::Int32 OR i32 = 31::Int32) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT countIf(i32 IN range(100) AND i32 IN range(1, 150)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);

SELECT '-- the chains become lists';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE i32 = 1::Int32 OR i32 = 2::Int32 OR i32 = -1::Int32) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE i32 != 1::Int32 AND i32 != 2::Int32 AND i32 != -1::Int32) WHERE explain LIKE 'WHERE%';

SELECT '-- a shard does not fold a cast of 1 MiB or more, so such a list is sent without its type';
SELECT explain LIKE '% IN _CAST(%' FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE lc = repeat('1', 300000)::LowCardinality(String) OR lc = repeat('2', 300000)::LowCardinality(String) OR lc = repeat('3', 300000)::LowCardinality(String)) WHERE explain LIKE 'WHERE%';
SELECT explain LIKE '% IN (%', explain LIKE '%_CAST%' FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE lc = repeat('1', 400000)::LowCardinality(String) OR lc = repeat('2', 400000)::LowCardinality(String) OR lc = repeat('3', 400000)::LowCardinality(String)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type) WHERE lc = repeat('1', 600000)::LowCardinality(String) OR lc = repeat('2', 600000)::LowCardinality(String) OR lc = '3'::LowCardinality(String);

SELECT '-- a list whose literal keeps its type is sent as it is written';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE i64 IN (0, 255, 256, 65535, 65536, 4294967295, 4294967296, 18446744073709551615, -1, -128, -129, -32768, -32769, -2147483648, -2147483649, -9223372036854775808, 1.5, true, NULL)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE (i64, lc) IN ((1, 'a'), (-300, 'b'))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE e = 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR e = 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR e = 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE e != 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND e != 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AND e != 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_list_type WHERE toString(e) = 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR toString(e) = 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) OR toString(e) = 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) WHERE explain LIKE 'WHERE%';

SELECT '-- an Enum constant goes to the list in the type of the expression';
WITH 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c1, 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c2, 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c3 SELECT countIf(i32 = c1 OR i32 = c2 OR i32 = c3), countIf(i32 != c1 AND i32 != c2 AND i32 != c3) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
WITH 'x'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c1, 'y'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c2, 'a'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c3 SELECT countIf(e = c1 OR e = c2 OR e = c3), countIf(e != c1 AND e != c2 AND e != c3) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 WITH 'a'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c1, 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c2, 'd'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c3 SELECT count() FROM t_in_list_type WHERE i32 = c1 OR i32 = c2 OR i32 = c3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 WITH 'x'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c1, 'y'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c2, 'a'::Enum8('x' = 1, 'y' = 2, 'a' = 4) AS c3 SELECT count() FROM t_in_list_type WHERE e = c1 OR e = c2 OR e = c3) WHERE explain LIKE 'WHERE%';

SELECT '-- an Enum in a tuple is compared by name with a String and by value with an Enum';
WITH ('a', -1)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c1, ('b', 0)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c2, ('c', 3)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c3 SELECT countIf(materialize((e, i32)) = c1 OR materialize((e, i32)) = c2 OR materialize((e, i32)) = c3), countIf(materialize((e, i32)) != c1 AND materialize((e, i32)) != c2 AND materialize((e, i32)) != c3) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);
WITH ('a', -1)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c1, ('b', 0)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c2, ('c', 3)::Tuple(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4), Int32) AS c3 SELECT countIf(materialize((toString(e), i32)) = c1 OR materialize((toString(e), i32)) = c2 OR materialize((toString(e), i32)) = c3), countIf(materialize((toString(e), i32)) != c1 AND materialize((toString(e), i32)) != c2 AND materialize((toString(e), i32)) != c3) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_list_type);

SELECT '-- a chain that is kept can have an Enum value that is not in the definition';
WITH 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c1, arrayElement(['a']::Array(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)), 5) AS c2 SELECT countIf(e = c1 OR e = c2 OR e = 2.5) FROM t_in_list_type;
WITH 'b'::Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4) AS c1, arrayElement(['a']::Array(Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)), 5) AS c2 SELECT countIf(e != c1 AND e != c2 AND e != 2.5) FROM t_in_list_type;

DROP TABLE t_in_list_type;
