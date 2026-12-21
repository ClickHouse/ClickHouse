-- `splitBy*`/`alphaTokens`, `arrayElement` with an integer index and `in` with a built set cannot throw, so a condition
-- made of them is not kept in WHERE behind the conditions written before it (see 05830_prewhere_like_constant_pattern_not_held_back).

SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
SET move_all_conditions_to_prewhere = 1;
SET enable_multiple_prewhere_read_steps = 1;
SET query_plan_merge_filters = 1;
SET optimize_functions_to_subcolumns = 0;
SET explain_query_plan_default = 'legacy';
SET short_circuit_function_evaluation = 'enable';
SET optimize_move_to_prewhere_respect_short_circuit = 1;
SET use_statistics = 0;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS t_tokens_prewhere;
DROP TABLE IF EXISTS t_tokens_prewhere_set;

CREATE TABLE t_tokens_prewhere (a String, b String, s String, n UInt8) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_tokens_prewhere VALUES ('one', '1', '2025-05-16 07:20:20', 1), ('two', '2', 'invaliddatetime', 2);

CREATE TABLE t_tokens_prewhere_set (x UInt16) ENGINE = Set;
INSERT INTO t_tokens_prewhere_set VALUES (1);

-- The first condition reads every queried column, so it stays in WHERE. The condition after it is still moved.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND splitByChar('_', s)[1] IN ('p-1'))
WHERE explain ILIKE '%Prewhere filter column: in(arrayElement(splitByChar(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND notEmpty(splitByString('ab', s)))
WHERE explain ILIKE '%Prewhere filter column: notEmpty(splitByString(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND notEmpty(splitByWhitespace(s)))
WHERE explain ILIKE '%Prewhere filter column: notEmpty(splitByWhitespace(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND notEmpty(splitByNonAlpha(s)))
WHERE explain ILIKE '%Prewhere filter column: notEmpty(splitByNonAlpha(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND notEmpty(alphaTokens(s)))
WHERE explain ILIKE '%Prewhere filter column: notEmpty(alphaTokens(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND splitByChar('_', s)[n] = 'p-1')
WHERE explain ILIKE '%Prewhere filter column: equals(arrayElement(splitByChar(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND startsWith(s, 'p') IN (1, 2))
WHERE explain ILIKE '%Prewhere filter column: in(startsWith(%';

-- The constant first condition of the issue #138814 cannot be moved, which kept the condition after it in WHERE.
SELECT count() FROM (EXPLAIN actions = 1 SELECT sum(length(a)) FROM t_tokens_prewhere WHERE 1 = 1 AND b != 'x' AND arrayElement(splitByChar('_', s), 1) IN ('p-1'))
WHERE explain ILIKE '%Prewhere filter column:%in(arrayElement(splitByChar(%';

-- A function that can throw inside them still waits behind the conditions before it.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0
    AND splitByChar('_', toString(toDateTime64(s, 3)))[1] IN ('2025-05-16 07:20:20.000'))
WHERE explain ILIKE '%Prewhere filter column:%';
SELECT a FROM t_tokens_prewhere WHERE a = 'one' AND splitByChar('_', toString(toDateTime64(s, 3)))[1] IN ('2025-05-16 07:20:20.000')
SETTINGS move_primary_key_columns_to_end_of_prewhere = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0
    AND toString(toDateTime64(s, 3)) IN ('2025-05-16 07:20:20.000'))
WHERE explain ILIKE '%Prewhere filter column:%';
SELECT a FROM t_tokens_prewhere WHERE a = 'one' AND toString(toDateTime64(s, 3)) IN ('2025-05-16 07:20:20.000')
SETTINGS move_primary_key_columns_to_end_of_prewhere = 1;

-- A set whose key type differs from the left operand converts it, so this `in` is still treated as one that can throw.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere WHERE sipHash64(a, b, s, n) != 0 AND startsWith(s, 'p') IN t_tokens_prewhere_set)
WHERE explain ILIKE '%Prewhere filter column:%';

-- A non-constant index 0 gives the default value.
SELECT [1, 2][number - number], materialize([1, 2])[number - number] FROM numbers(1);

SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS t_tokens_prewhere_wrapped;
DROP TABLE IF EXISTS t_tokens_prewhere_set_u8;

CREATE TABLE t_tokens_prewhere_wrapped (a String, b String, s String, nn Nullable(UInt8), ln LowCardinality(UInt8),
    ls LowCardinality(String), ns Nullable(String), lns LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_tokens_prewhere_wrapped VALUES ('one', '1', 'p-1_x', 1, 1, 'p-1', 'p-1', 'p-1'), ('two', '2', 'q_y', 2, 2, 'q', NULL, NULL);

CREATE TABLE t_tokens_prewhere_set_u8 (x UInt8) ENGINE = Set;
INSERT INTO t_tokens_prewhere_set_u8 VALUES (1);

-- A non-constant `Nullable` or `LowCardinality` index gives the default value too.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, s, nn) != 0 AND splitByChar('_', s)[nn] = 'p-1')
WHERE explain ILIKE '%Prewhere filter column: equals(arrayElement(splitByChar(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, s, ln) != 0 AND splitByChar('_', s)[ln] = 'p-1')
WHERE explain ILIKE '%Prewhere filter column: equals(arrayElement(splitByChar(%';

-- The left operand of `in` matches the set key up to `Nullable` and `LowCardinality`.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, ls) != 0 AND startsWith(ls, 'p') IN t_tokens_prewhere_set_u8)
WHERE explain ILIKE '%Prewhere filter column: in(startsWith(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, ns) != 0 AND startsWith(ns, 'p') IN t_tokens_prewhere_set_u8)
WHERE explain ILIKE '%Prewhere filter column: in(startsWith(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, lns) != 0 AND startsWith(lns, 'p') IN t_tokens_prewhere_set_u8)
WHERE explain ILIKE '%Prewhere filter column: in(startsWith(%';

-- `splitByRegexp` with a one-character literal pattern runs `splitByChar`, other patterns are still treated as ones that can throw.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, s) != 0 AND splitByRegexp('_', s)[1] IN ('p-1'))
WHERE explain ILIKE '%Prewhere filter column: in(arrayElement(splitByChar(%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, s) != 0 AND splitByRegexp('_+', s)[1] IN ('p-1'))
WHERE explain ILIKE '%Prewhere filter column:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_tokens_prewhere_wrapped WHERE sipHash64(a, b, s) != 0 AND splitByRegexp('.', s)[1] IN ('p-1'))
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_tokens_prewhere;
DROP TABLE t_tokens_prewhere_set;
DROP TABLE t_tokens_prewhere_wrapped;
DROP TABLE t_tokens_prewhere_set_u8;
