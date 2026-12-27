-- Tags: shard

-- RESPECT NULLS keeps NULL elements, through the alias and the function name
SELECT array_agg(x) RESPECT NULLS, ARRAY_AGG(x) RESPECT NULLS, groupArray(x) RESPECT NULLS, groupArray_respect_nulls(x), toTypeName(array_agg(x) RESPECT NULLS)
FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7);

-- Without the modifier and with IGNORE NULLS nothing changes, and the calls stay distinct in one query
-- (aliased: the column name of f(x) RESPECT NULLS is f(x))
SELECT array_agg(x) AS a, groupArray(x) AS b, groupArray(x) IGNORE NULLS AS c, groupArray(x) RESPECT NULLS AS d, toTypeName(array_agg(x))
FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7);

-- max_size, String, LowCardinality(Nullable(String))
SELECT groupArray(3)(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7);
SELECT groupArray(s) RESPECT NULLS FROM VALUES('s Nullable(String)', 'a', NULL, 'b');
SELECT groupArray(s) RESPECT NULLS, toTypeName(groupArray(s) RESPECT NULLS)
FROM (SELECT toLowCardinality(s) AS s FROM VALUES('s Nullable(String)', 'a', NULL, 'b'));

-- Variant and Dynamic
SELECT groupArray(v), groupArray(v) RESPECT NULLS, toTypeName(groupArray(v) RESPECT NULLS)
FROM (SELECT CAST(x, 'Variant(Int32, String)') AS v FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7));
SELECT groupArray(d), groupArray(d) RESPECT NULLS
FROM (SELECT CAST(x, 'Dynamic') AS d FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7));

-- Types that cannot hold NULL
SELECT groupArray(x) RESPECT NULLS, toTypeName(groupArrayState(x) RESPECT NULLS) FROM VALUES('x Int32', 1, 2);
SELECT groupArray(s) RESPECT NULLS FROM VALUES('s String', 'a', 'b');

-- Only NULL, and empty input
SELECT groupArray(NULL) RESPECT NULLS, toTypeName(groupArray(NULL) RESPECT NULLS) FROM numbers(3);
SELECT groupArray(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', NULL) WHERE 0;

-- GROUP BY with an all-NULL group
SELECT k, groupArray(x) RESPECT NULLS FROM VALUES('k UInt8, x Nullable(Int32)', (1, NULL), (2, 5), (1, NULL), (2, NULL)) GROUP BY k ORDER BY k;

-- The f(if(c, x, NULL)) -> fIf(x, c) rewrite must not apply
SELECT groupArray(if(number % 2 = 0, NULL, number)) RESPECT NULLS FROM numbers(4) SETTINGS optimize_rewrite_aggregate_function_with_if = 1;

-- Combinators
SELECT groupArrayIf(x, id != 2) RESPECT NULLS FROM VALUES('id UInt8, x Nullable(Int32)', (1, NULL), (2, 42), (3, 7));
SELECT arraySort(groupArrayDistinct(x) RESPECT NULLS) FROM VALUES('x Nullable(Int32)', NULL, 1, NULL, 1);
SELECT groupArrayArray(a) RESPECT NULLS FROM VALUES('a Array(Nullable(Int32))', [1, NULL], [NULL]);
SELECT groupArrayTuple(t) RESPECT NULLS, toTypeName(groupArrayStateTuple(t) RESPECT NULLS) FROM VALUES('t Tuple(Nullable(Int32), Int32)', (NULL, 1), (2, 3));
SELECT groupArray(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', NULL, 1) SETTINGS aggregate_functions_null_for_empty = 1;

-- States
SELECT toTypeName(groupArrayState(x) RESPECT NULLS) FROM VALUES('x Nullable(Int32)', NULL, 1);
SELECT groupArrayMerge(s) RESPECT NULLS, groupArray_respect_nullsMerge(s), merge(s)
FROM (SELECT groupArrayState(x) RESPECT NULLS AS s FROM VALUES('x Nullable(Int32)', NULL, 1));
SELECT finalizeAggregation(s) FROM (SELECT groupArrayState(x) RESPECT NULLS AS s FROM VALUES('x Nullable(Int32)', NULL, 1));
SELECT groupArrayMerge(s) FROM (SELECT groupArrayState(x) RESPECT NULLS AS s FROM VALUES('x Nullable(Int32)', NULL, 1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arraySort(groupArray(s) RESPECT NULLS)
FROM (SELECT groupArrayState(x) RESPECT NULLS AS s FROM VALUES('x Nullable(Int32)', NULL, 1) UNION ALL SELECT groupArrayState(x) RESPECT NULLS AS s FROM VALUES('x Nullable(Int32)', 2));

DROP TABLE IF EXISTS t_group_array_respect_nulls;
CREATE TABLE t_group_array_respect_nulls (k UInt8, s AggregateFunction(groupArray_respect_nulls, Nullable(Int32))) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO t_group_array_respect_nulls SELECT 1, groupArrayState(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', NULL, 1);
INSERT INTO t_group_array_respect_nulls SELECT 1, groupArrayState(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', 2, NULL);
SELECT k, arraySort(groupArrayMerge(s) RESPECT NULLS) FROM t_group_array_respect_nulls GROUP BY k;
OPTIMIZE TABLE t_group_array_respect_nulls FINAL;
SELECT k, arraySort(finalizeAggregation(s)) FROM t_group_array_respect_nulls;
DROP TABLE t_group_array_respect_nulls;

-- The nulls action on the new name itself
SELECT groupArray_respect_nulls(x) IGNORE NULLS FROM VALUES('x Nullable(Int32)', NULL, 1);
SELECT groupArray_respect_nulls(x) RESPECT NULLS FROM VALUES('x Nullable(Int32)', NULL, 1); -- { serverError NOT_IMPLEMENTED }

-- Window
SELECT id, groupArray(x) RESPECT NULLS OVER (ORDER BY id) FROM VALUES('id UInt8, x Nullable(Int32)', (1, NULL), (2, 42), (3, NULL)) ORDER BY id;

-- Distributed: the shards build groupArray_respect_nulls states and the initiator merges them
SELECT arraySort(groupArray(x) RESPECT NULLS) FROM remote('127.0.0.{1,2}', system.one) ARRAY JOIN CAST([NULL, 1], 'Array(Nullable(Int32))') AS x;
SELECT length(groupArray(v)), length(groupArray(v) RESPECT NULLS) FROM remote('127.0.0.{1,2}', system.one) ARRAY JOIN CAST([NULL, 'a'], 'Array(Variant(Int32, String))') AS v;
