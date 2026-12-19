-- `optimize_rewrite_has_to_in` rewrites `has`/`notHas` over a constant array also for a `Nullable`, `LowCardinality`
-- or `LowCardinality(Nullable)` needle. The rewritten node keeps the `UInt8` result of `has` and its NULL semantics:
-- a NULL needle is not found in an array without NULL, so `has` is 0 and `notHas` is 1 for it.

SET enable_analyzer = 1;
SET optimize_rewrite_has_to_in = 1;
SET explain_query_plan_default = 'legacy';
SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;
SET force_primary_key_reverse_order = 0;
SET transform_null_in = 0;

DROP TABLE IF EXISTS t_has_in;

CREATE TABLE t_has_in
(
    id UInt32,
    n Nullable(String),
    l LowCardinality(String),
    ln LowCardinality(Nullable(String))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO t_has_in VALUES (1, 'a', 'a', 'a'), (2, 'b', 'c', 'b'), (3, NULL, 'b', NULL), (4, 'c', 'a', 'c');

SELECT '-- rewritten functions and their result types';
SELECT extract(explain, 'function_name: \\w+, function_type: \\w+, result_type: [\\w()]+')
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT has(['a', 'b'], n), notHas(['a', 'b'], l), NOT has(['a', 'b'], ln) FROM t_has_in)
WHERE explain LIKE '%function_name: %' AND explain NOT LIKE '%Array(%';

SELECT toTypeName(has(['a', 'b'], n)), toTypeName(notHas(['a', 'b'], l)), toTypeName(has(['a', 'b'], ln)) FROM t_has_in LIMIT 1;

SELECT '-- SELECT list, transform_null_in = 0';
SELECT id,
    has(['a', 'b'], n), notHas(['a', 'b'], n), NOT has(['a', 'b'], n),
    has(['a', 'b'], l), notHas(['a', 'b'], l), NOT has(['a', 'b'], l),
    has(['a', 'b'], ln), notHas(['a', 'b'], ln), NOT has(['a', 'b'], ln)
FROM t_has_in ORDER BY id;

SELECT id, has(['a', 'b'], n) + 1, if(notHas(['a', 'b'], ln), 'not found', 'found'), has(['a', 'b'], l) AND NOT has(['a', 'b'], n)
FROM t_has_in ORDER BY id;

SELECT number, has([1, 3], if(number = 2, NULL, number)), notHas([1, 3], if(number = 2, NULL, number)) FROM numbers(4);

SELECT '-- WHERE, transform_null_in = 0';
SELECT 'has n', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], n);
SELECT 'notHas n', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], n);
SELECT 'NOT has n', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], n);
SELECT 'has l', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], l);
SELECT 'notHas l', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], l);
SELECT 'NOT has l', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], l);
SELECT 'has ln', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], ln);
SELECT 'notHas ln', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], ln);
SELECT 'NOT has ln', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], ln);

SET transform_null_in = 1;

SELECT '-- rewritten functions and their result types, transform_null_in = 1';
SELECT extract(explain, 'function_name: \\w+, function_type: \\w+, result_type: [\\w()]+')
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT has(['a', 'b'], n), notHas(['a', 'b'], l), NOT has(['a', 'b'], ln) FROM t_has_in)
WHERE explain LIKE '%function_name: %' AND explain NOT LIKE '%Array(%';

SELECT '-- SELECT list, transform_null_in = 1';
SELECT id,
    has(['a', 'b'], n), notHas(['a', 'b'], n), NOT has(['a', 'b'], n),
    has(['a', 'b'], l), notHas(['a', 'b'], l), NOT has(['a', 'b'], l),
    has(['a', 'b'], ln), notHas(['a', 'b'], ln), NOT has(['a', 'b'], ln)
FROM t_has_in ORDER BY id;

SELECT id, has(['a', 'b'], n) + 1, if(notHas(['a', 'b'], ln), 'not found', 'found'), has(['a', 'b'], l) AND NOT has(['a', 'b'], n)
FROM t_has_in ORDER BY id;

SELECT number, has([1, 3], if(number = 2, NULL, number)), notHas([1, 3], if(number = 2, NULL, number)) FROM numbers(4);

SELECT '-- WHERE, transform_null_in = 1';
SELECT 'has n', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], n);
SELECT 'notHas n', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], n);
SELECT 'NOT has n', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], n);
SELECT 'has l', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], l);
SELECT 'notHas l', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], l);
SELECT 'NOT has l', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], l);
SELECT 'has ln', arraySort(groupArray(id)) FROM t_has_in WHERE has(['a', 'b'], ln);
SELECT 'notHas ln', arraySort(groupArray(id)) FROM t_has_in WHERE notHas(['a', 'b'], ln);
SELECT 'NOT has ln', arraySort(groupArray(id)) FROM t_has_in WHERE NOT has(['a', 'b'], ln);

SET transform_null_in = 0;

DROP TABLE t_has_in;

-- The rewritten predicate uses a `text` index: `nullIn` for a `Nullable` column, and `in` over a cast that drops
-- `LowCardinality`, which the index looks through.
DROP TABLE IF EXISTS t_has_in_text;

CREATE TABLE t_has_in_text
(
    id UInt32,
    n Nullable(String),
    l LowCardinality(String),
    ln LowCardinality(Nullable(String)),
    INDEX idx_n n TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_l l TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_ln ln TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';

INSERT INTO t_has_in_text VALUES
    (1, 'alpha', 'alpha', 'alpha'), (2, NULL, 'bravo', NULL),
    (3, 'charlie', 'charlie', 'charlie'), (4, 'delta', 'delta', 'delta'),
    (5, 'echo', 'echo', 'echo'), (6, NULL, 'foxtrot', NULL);

SELECT '-- text index on Nullable(String)';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], n)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], n) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_n';
SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], n) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_n', transform_null_in = 1;
SELECT id FROM t_has_in_text WHERE notHas(['charlie', 'delta'], n) ORDER BY id;

SELECT '-- text index on LowCardinality(String)';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], l)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], l) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_l';
SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], l) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_l', transform_null_in = 1;

SELECT '-- text index on LowCardinality(Nullable(String))';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], ln)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT id FROM t_has_in_text WHERE has(['charlie', 'delta'], ln) ORDER BY id SETTINGS force_data_skipping_indices = 'idx_ln';
SELECT id FROM t_has_in_text WHERE notHas(['charlie', 'delta'], ln) ORDER BY id;

DROP TABLE t_has_in_text;

-- Key analysis (the primary key and `minmax` indexes) matches a key column under the cast that drops `LowCardinality`,
-- including types for which the cast has no known monotonicity, such as `FixedString` and `Nullable(String)`.
DROP TABLE IF EXISTS t_has_in_keys;

CREATE TABLE t_has_in_keys
(
    id UInt32,
    l LowCardinality(String),
    ln LowCardinality(Nullable(String)),
    lf LowCardinality(FixedString(2)),
    n Nullable(String),
    INDEX mm_ln ln TYPE minmax GRANULARITY 1,
    INDEX mm_lf lf TYPE minmax GRANULARITY 1,
    INDEX mm_n n TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY l
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';

INSERT INTO t_has_in_keys SELECT
    number,
    leftPad(toString(number), 2, '0'),
    if(number % 10 = 0, NULL, leftPad(toString(number), 2, '0')),
    toFixedString(leftPad(toString(number), 2, '0'), 2),
    if(number % 10 = 0, NULL, leftPad(toString(number), 2, '0'))
FROM numbers(100);

SELECT '-- primary key on LowCardinality(String)';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_keys WHERE has(['42'], l)) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';
SELECT '-- minmax on LowCardinality(Nullable(String))';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_keys WHERE has(['42'], ln)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT '-- minmax on LowCardinality(FixedString(2))';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_keys WHERE has([toFixedString('42', 2)], lf)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT '-- minmax on Nullable(String)';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT id FROM t_has_in_keys WHERE has(['42'], n)) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT count() FROM t_has_in_keys WHERE has(['42', '77'], l) SETTINGS force_primary_key = 1;
SELECT count() FROM t_has_in_keys WHERE has(['42', '77'], ln) SETTINGS force_data_skipping_indices = 'mm_ln';
SELECT count() FROM t_has_in_keys WHERE notHas(['42', '77'], ln);
SELECT count() FROM t_has_in_keys WHERE has([toFixedString('42', 2), toFixedString('77', 2)], lf) SETTINGS force_data_skipping_indices = 'mm_lf';
SELECT count() FROM t_has_in_keys WHERE has(['42', '77'], n) SETTINGS force_data_skipping_indices = 'mm_n';
SELECT count() FROM t_has_in_keys WHERE notHas(['42', '77'], n);

DROP TABLE t_has_in_keys;

-- A `Bool` may hold a raw byte other than 0 or 1 (e.g. from `reinterpret`). `has` compares it as is, so a `Nullable`
-- or `LowCardinality` `Bool` needle is not rewritten: the set and the cast that drops `LowCardinality` normalize it.
SET allow_suspicious_low_cardinality_types = 1;

SELECT '-- raw Bool needles';
SELECT
    has([2], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    notHas([2], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    has([1], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    has([2], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    notHas([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([true], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([true], materialize(toLowCardinality(toNullable(reinterpret(unhex('02'), 'Bool')))));

SELECT
    has([2], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    notHas([2], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    has([1], materialize(toNullable(reinterpret(unhex('02'), 'Bool')))),
    has([2], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    notHas([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([true], materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool')))),
    has([true], materialize(toLowCardinality(toNullable(reinterpret(unhex('02'), 'Bool')))))
SETTINGS transform_null_in = 1;

-- Key analysis does not look through the cast of a `LowCardinality(Bool)` key, which normalizes such a byte.
DROP TABLE IF EXISTS t_has_in_bool;

CREATE TABLE t_has_in_bool (id UInt64, b LowCardinality(Bool))
ENGINE = MergeTree
ORDER BY b
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_has_in_bool
SELECT number, toLowCardinality(reinterpret(unhex(if(number = 0, '02', if(number = 1, '01', '00'))), 'Bool'))
FROM numbers(3);

SELECT '-- LowCardinality(Bool) key';
SELECT arraySort(groupArray(id)) FROM t_has_in_bool WHERE CAST(b, 'Bool') = true SETTINGS optimize_move_to_prewhere = 0;
SELECT arraySort(groupArray(id)) FROM t_has_in_bool WHERE CAST(b, 'Bool') = true SETTINGS optimize_move_to_prewhere = 0, use_primary_key = 0;
SELECT arraySort(groupArray(id)) FROM t_has_in_bool WHERE has([true], b);

DROP TABLE t_has_in_bool;

-- `SimpleAggregateFunction(f, Bool)` keeps `Bool` values under its own name, and the cast normalizes it as well.
SELECT '-- raw SimpleAggregateFunction(any, Bool) needles';
SELECT
    has([2], materialize(toLowCardinality(reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)')))),
    has([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)')))),
    notHas([1], materialize(toLowCardinality(reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)'))));

DROP TABLE IF EXISTS t_has_in_simple_bool;

CREATE TABLE t_has_in_simple_bool (id UInt64, b LowCardinality(SimpleAggregateFunction(any, Bool)))
ENGINE = MergeTree
ORDER BY b
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_has_in_simple_bool
SELECT number, toLowCardinality(reinterpret(unhex(if(number = 0, '02', if(number = 1, '01', '00'))), 'SimpleAggregateFunction(any, Bool)'))
FROM numbers(3);

SELECT '-- LowCardinality(SimpleAggregateFunction(any, Bool)) key';
SELECT arraySort(groupArray(id)) FROM t_has_in_simple_bool WHERE CAST(b, 'SimpleAggregateFunction(any, Bool)') = true SETTINGS optimize_move_to_prewhere = 0;
SELECT arraySort(groupArray(id)) FROM t_has_in_simple_bool WHERE CAST(b, 'SimpleAggregateFunction(any, Bool)') = true SETTINGS optimize_move_to_prewhere = 0, use_primary_key = 0;

DROP TABLE t_has_in_simple_bool;

-- The same holds for a raw `Bool` element of the array with a wrapped numeric needle: the set normalizes the element.
SELECT '-- raw Bool elements';
SELECT number,
    has([reinterpret(unhex('02'), 'Bool')], toNullable(number)),
    notHas([reinterpret(unhex('02'), 'Bool')], toNullable(number)),
    has([reinterpret(unhex('02'), 'Bool')], toLowCardinality(number)),
    notHas([reinterpret(unhex('02'), 'Bool')], toLowCardinality(number)),
    has([reinterpret(unhex('02'), 'Bool')], toLowCardinality(toNullable(number))),
    has([reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)')], toNullable(number))
FROM numbers(1, 2);

SELECT number,
    has([reinterpret(unhex('02'), 'Bool')], toNullable(number)),
    notHas([reinterpret(unhex('02'), 'Bool')], toNullable(number)),
    has([reinterpret(unhex('02'), 'Bool')], toLowCardinality(number)),
    notHas([reinterpret(unhex('02'), 'Bool')], toLowCardinality(number)),
    has([reinterpret(unhex('02'), 'Bool')], toLowCardinality(toNullable(number))),
    has([reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)')], toNullable(number))
FROM numbers(1, 2)
SETTINGS transform_null_in = 1;
