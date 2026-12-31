-- https://github.com/ClickHouse/ClickHouse/issues/147016
-- `assumeNotNull` returns the value stored under a NULL. A constant NULL stores 0 there, these rows store what was computed.
-- Index analysis and projection matching drop `materialize`, so they must not use a value computed from a constant NULL.

SET enable_parallel_replicas = 0, explain_query_plan_default = 'legacy'; -- for the EXPLAIN below
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;

DROP TABLE IF EXISTS t_assume;

CREATE TABLE t_assume (id UInt32, k Nullable(UInt32)) ENGINE = MergeTree ORDER BY k PARTITION BY id SETTINGS allow_nullable_key = 1;
INSERT INTO t_assume VALUES (1, 1), (2, 2), (3, 3);

SELECT 'true', arraySort(groupArray(id)) FROM t_assume WHERE assumeNotNull(nullIf(materialize(0), 0) + 42);
SELECT 'true, count', count() FROM t_assume WHERE assumeNotNull(nullIf(materialize(0), 0) + 42);
SELECT 'false, count', count() FROM t_assume WHERE NOT assumeNotNull(nullIf(materialize(0), 0) + 42);
SELECT 'key', arraySort(groupArray(id)) FROM t_assume WHERE id < assumeNotNull(nullIf(materialize(0), 0) + 42);
SELECT 'NULL and a partition key', count() FROM t_assume WHERE assumeNotNull(id + nullIf(materialize(0), 0)) = 2;
SELECT 'NULL and a virtual column', groupArray(id) FROM t_assume WHERE assumeNotNull(toUInt32(_partition_id) + nullIf(materialize(0), 0)) = 2;
SELECT 'NULL of a constant that is not folded', groupArray(id) FROM t_assume WHERE assumeNotNull(toUInt32(_partition_id) + nullIf(materialize(identity(0)), 0)) = 2;
SELECT 'lambda captures the NULL', arraySort(groupArray(id)) FROM t_assume WHERE arrayExists(x -> assumeNotNull(hypot(nullIf(materialize(0), 0), x)) != 0, [42]);
SELECT 'lambda makes the NULL of a constant', arraySort(groupArray(id)) FROM (SELECT id, materialize(0) AS y FROM t_assume) WHERE arrayExists(x -> assumeNotNull(nullIf(x AND y, 0) + 42) != 0, [1]);
SELECT 'lambda gets the NULL in an array', arraySort(groupArray(id)) FROM t_assume WHERE arrayExists(x -> assumeNotNull(x) = 43, [nullIf(materialize(0), 0) + 43]);
SELECT 'lambda below makes the NULL', arraySort(groupArray(id)) FROM (SELECT id, materialize(0) AS y FROM t_assume) WHERE arrayExists(x -> assumeNotNull(x) = 43, arrayMap(z -> nullIf(z AND y, 0) + 43, [1]));
SELECT 'lambda captured by a lambda', arraySort(groupArray(id)) FROM t_assume WHERE arrayExists(q -> arrayExists(x -> assumeNotNull(nullIf(materialize(0), 0) + x) = 43, [q]), [43]);

DROP TABLE IF EXISTS t_assume_projection;
CREATE TABLE t_assume_projection (id UInt32, v UInt32, PROJECTION by_v (SELECT id, v ORDER BY v)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_assume_projection SELECT number, number FROM numbers(100);
SELECT 'projection', groupArray(id) FROM t_assume_projection WHERE v = 5 AND id > assumeNotNull(nullIf(materialize(0), 0) + 42) SETTINGS force_optimize_projection_name = 'by_v';
SELECT 'projection keeps the row', groupArray(id) FROM t_assume_projection WHERE v = 5 AND id < assumeNotNull(nullIf(materialize(0), 0) + 42) SETTINGS force_optimize_projection_name = 'by_v';

DROP TABLE IF EXISTS t_assume_p;
CREATE TABLE t_assume_p (id UInt32, p UInt32, INDEX ix id TYPE set(0)) ENGINE = MergeTree ORDER BY id PARTITION BY p;
INSERT INTO t_assume_p VALUES (1, 0), (2, 0), (3, 1);
SELECT 'partition value', arraySort(groupArray(id)) FROM t_assume_p WHERE id < assumeNotNull(nullIf(p, 0) + 42) SETTINGS use_constant_folding_in_index_analysis = 1;
SELECT 'partition value that is not folded', groupArray(id) FROM t_assume_p WHERE id < 100 AND assumeNotNull(id + nullIf(identity(p), 0)) = 2 SETTINGS use_constant_folding_in_index_analysis = 1; -- `id < 100` keeps the index in use

DROP TABLE IF EXISTS t_assume_array;
CREATE TABLE t_assume_array (arr Array(Nullable(UInt32))) ENGINE = MergeTree ORDER BY tuple() PARTITION BY arr SETTINGS allow_nullable_key = 1;
INSERT INTO t_assume_array SELECT [nullIf(materialize(0), 0) + 43];
SELECT 'partition value with a NULL inside', groupArray(arr) FROM t_assume_array WHERE arrayExists(x -> assumeNotNull(x) = 43, arr) SETTINGS use_constant_folding_in_index_analysis = 1;

-- The unknown value must not be taken for a column that has the name of the expression.
DROP TABLE IF EXISTS t_assume_name;
CREATE TABLE t_assume_name (`assumeNotNull(plus(nullIf(0, 0), 42))` UInt32) ENGINE = MergeTree ORDER BY `assumeNotNull(plus(nullIf(0, 0), 42))`;
INSERT INTO t_assume_name VALUES (7);
SELECT 'column with the name of the expression', groupArray(`assumeNotNull(plus(nullIf(0, 0), 42))`) FROM t_assume_name WHERE assumeNotNull(nullIf(materialize(0), 0) + 42) = 42;

-- The same for an expression over the unknown value: these columns have the names that index analysis could give to it.
DROP TABLE IF EXISTS t_assume_parent;
CREATE TABLE t_assume_parent
(
    `plus(, 1)` UInt16, `mapKeys()` Array(String), arr Array(UInt8), `arrayStringConcat(arrayMap(lambda(tuple(x), __depends_on_argument_names_), arr))` String,
    INDEX i1 `plus(, 1)` TYPE set(0), INDEX i2 `mapKeys()` TYPE tokenbf_v1(256, 2, 0), INDEX i3 `mapKeys()` TYPE text(tokenizer = array),
    INDEX i4 `arrayStringConcat(arrayMap(lambda(tuple(x), __depends_on_argument_names_), arr))` TYPE tokenbf_v1(256, 2, 0)
)
ENGINE = MergeTree ORDER BY `plus(, 1)`;
INSERT INTO t_assume_parent VALUES (7, ['b'], [1], 'c');
SELECT 'function of it, set index', groupArray(`plus(, 1)`) FROM t_assume_parent WHERE assumeNotNull(nullIf(materialize(0), 0)) + 1 = 1;
SELECT 'function of it, key', groupArray(`plus(, 1)`) FROM t_assume_parent WHERE assumeNotNull(nullIf(materialize(0), 0)) + 1 = 1 SETTINGS analyze_index_match_key_by_structure = 0, use_skip_indexes = 0;
SELECT 'map with it, text indexes', groupArray(`plus(, 1)`) FROM t_assume_parent WHERE mapContains(map('a', assumeNotNull(nullIf(materialize('d'), 'd'))), 'a');
SELECT 'element of an unknown map, text index', groupArray(`plus(, 1)`) FROM t_assume_parent WHERE arrayFirst((m, x) -> assumeNotNull(x) = 42, [map('a', toString(arr[1]))], [nullIf(materialize(0), 0) + 42])['a'] = '1';
SELECT 'lambda with it, text index', groupArray(`plus(, 1)`) FROM t_assume_parent WHERE arrayStringConcat(arrayMap(x -> assumeNotNull(if(x = 0, NULL, toString(x))), arr)) = '1';

-- Two lambdas with an unknown value must not be taken for each other when the key is matched by names.
DROP TABLE IF EXISTS t_assume_lambda;
CREATE TABLE t_assume_lambda (arr Array(UInt32)) ENGINE = MergeTree ORDER BY arraySum(arrayMap(x -> assumeNotNull(if(x = 0, CAST(NULL, 'Nullable(UInt32)'), x)), arr));
INSERT INTO t_assume_lambda VALUES ([1]);
SELECT 'key with another lambda', groupArray(arr) FROM t_assume_lambda WHERE arraySum(arrayMap(x -> assumeNotNull(if(x = 0, CAST(NULL, 'Nullable(UInt32)'), x + 1)), arr)) = 2 SETTINGS analyze_index_match_key_by_structure = 0;

-- `if` computes a branch only where it is needed, or for all rows. The index stores 0 under the NULL here, the row has 12 / 3.
DROP TABLE IF EXISTS t_assume_lazy;
CREATE TABLE t_assume_lazy (a UInt32, b UInt32, INDEX ix assumeNotNull(if(b > 2, NULL, intDiv(a, b))) TYPE minmax) ENGINE = MergeTree ORDER BY tuple();
SET short_circuit_function_evaluation = 'enable';
INSERT INTO t_assume_lazy VALUES (12, 3);
SELECT 'index with a literal NULL', groupArray(b) FROM t_assume_lazy WHERE assumeNotNull(if(b > 2, NULL, intDiv(a, b))) = 4 SETTINGS short_circuit_function_evaluation = 'disable';

-- Only `materialize` of a constant is kept for projections: other uses of it neither add nor stop a match.
DROP TABLE IF EXISTS t_assume_group;
CREATE TABLE t_assume_group (a UInt32, b UInt32, PROJECTION p (SELECT assumeNotNull(if(b > 2, NULL, intDiv(a, materialize(b)))) AS k, count() GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_assume_group VALUES (12, 3);
SELECT 'group key', assumeNotNull(if(b > 2, NULL, intDiv(a, materialize(b)))) AS k, count() FROM t_assume_group GROUP BY k SETTINGS short_circuit_function_evaluation = 'disable';

DROP TABLE IF EXISTS t_assume_aggregate;
CREATE TABLE t_assume_aggregate (v UInt32, k Nullable(UInt32), PROJECTION agg (SELECT v % 10, assumeNotNull(k) % 3, count() GROUP BY v % 10, assumeNotNull(k) % 3)) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_assume_aggregate SELECT number, number FROM numbers(1000);
SELECT 'still used: an aggregate projection', count() FROM t_assume_aggregate WHERE materialize(v) % 10 = 5 AND assumeNotNull(k) % 3 = 1 SETTINGS force_optimize_projection_name = 'agg';

SELECT 'still pruned: a column', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume WHERE assumeNotNull(k) = 2) WHERE explain ILIKE '%Parts: 1/3%';
SELECT 'still pruned: a constant', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume WHERE id = assumeNotNull(materialize(toNullable(2)))) WHERE explain ILIKE '%Parts: 1/3%';
SELECT 'still pruned: a set', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume_p WHERE assumeNotNull(if(id IN (1, 2), toNullable(id), id + 5)) = 8 SETTINGS use_skip_indexes_on_data_read = 0) WHERE explain ILIKE '%Parts: 1/2%';
SELECT 'still pruned: a lambda', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume WHERE id = arraySum(arrayMap(x -> assumeNotNull(x) + 1, [materialize(toNullable(1))]))) WHERE explain ILIKE '%Parts: 1/3%';
SELECT 'still pruned: the other condition', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume WHERE id = 2 AND assumeNotNull(nullIf(materialize(0), 0) + 42)) WHERE explain ILIKE '%Parts: 1/3%';
SELECT 'still pruned: the other partition value', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume_p WHERE p = 1 AND id < assumeNotNull(nullIf(p, 0) + 42) SETTINGS use_constant_folding_in_index_analysis = 1) WHERE explain ILIKE '%Parts: 1/2%';
SELECT 'still pruned: OR with a partition value', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_assume_p WHERE (p = 1 OR id = 7) AND assumeNotNull(nullIf(id, 0)) > 0 SETTINGS use_constant_folding_in_index_analysis = 1, use_statistics_for_part_pruning = 0) WHERE explain ILIKE '%Parts: 1/2%';

DROP TABLE t_assume;
DROP TABLE t_assume_p;
DROP TABLE t_assume_array;
DROP TABLE t_assume_projection;
DROP TABLE t_assume_name;
DROP TABLE t_assume_parent;
DROP TABLE t_assume_lambda;
DROP TABLE t_assume_lazy;
DROP TABLE t_assume_group;
DROP TABLE t_assume_aggregate;
