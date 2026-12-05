-- Tests for rewrite of has([constant array], <expr>) -> <expr> IN (constant array)

SET parallel_replicas_local_plan = 1;
SET optimize_rewrite_has_to_in = 1;

DROP TABLE IF EXISTS tab;

SET explain_query_plan_default = 'legacy';
SET materialize_statistics_on_insert = 0; -- pin (randomized in CI): statistics built on INSERT add a Statistics step to EXPLAIN

CREATE TABLE tab
(
    id UInt32,
    v String,
    a Array(UInt32)
)
Engine = MergeTree
ORDER BY id
-- The granule-pruning assertion below counts `Granules: 0` lines in `EXPLAIN indexes=1`
-- and expects exactly one (the primary key). The default-on minmax index would add a
-- second pruning index, so opt out here to keep the test focused on the primary key.
SETTINGS add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab SELECT number, concat('Number', toString(number)), [number, number + 1, number + 2] from numbers(10000);

SET optimize_rewrite_has_to_in = 1;

-- basic test - 5 rows
SELECT COUNT(*) FROM tab WHERE has([118, 2355, 898, 7882, 77], id);

-- basic test - 3 rows
SELECT COUNT(*) FROM tab WHERE has(['Number33', 'Number77', 'Number9999'], v);

-- Use an expression
SELECT COUNT(*) FROM tab WHERE has([118, 2355, 898, 7882, 77], id / 5);

-- Use an expression
SELECT COUNT(*) FROM tab WHERE has(['Numb124', 'Numb', 'Number9999'], substr(v,1,4));

-- Confirm that FUNCTION in() is seen in plan
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab WHERE has([118, 2355, 898, 7882, 77], id)
    ) t WHERE explain like '%FUNCTION in%';

-- Confirm that FUNCTION in() is seen in plan
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab WHERE has(['Number33', 'Number77', 'Number9999'], v)
    ) t WHERE explain like '%FUNCTION in%';

-- Confirm that primary key index is used to skip with has -> in rewrite
SELECT COUNT(*) FROM (
    EXPLAIN indexes=1 SELECT COUNT(*) FROM tab WHERE has([82333,900000,100011], id)
    ) t WHERE explain like '%Granules: 0%';

-- Non const array, FUNCTION in() should not be seen
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab WHERE has(a, 5)
    ) t WHERE explain like '%FUNCTION in%';

SET optimize_rewrite_has_to_in = 0;

-- FUNCTION has() will be retained, FUNCTION in() should not be seen
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab WHERE has([118, 2355, 898, 7882, 77], id)
    ) t WHERE explain like '%FUNCTION in%';

SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab WHERE has(['Number33', 'Number77', 'Number9999'], v)
    ) t WHERE explain like '%FUNCTION in%';

DROP TABLE tab;

SET optimize_rewrite_has_to_in = 1;
-- Regression test for LowCardinality(Nullable(T)) needle: rewriting has() to in() would
-- change semantics on NULL values (and would also depend on transform_null_in for in()),
-- while has() returns 0 for NULL regardless. The pass must not rewrite in this case.

DROP TABLE IF EXISTS tab_lcn;

CREATE TABLE tab_lcn
(
    id UInt32,
    v LowCardinality(Nullable(String))
)
Engine = MergeTree
ORDER BY id;

INSERT INTO tab_lcn VALUES (1, 'a'), (2, 'b'), (3, NULL), (4, 'c'), (5, NULL);

SET optimize_rewrite_has_to_in = 1;

-- has() should be preserved for LowCardinality(Nullable). NULL rows return 0.
SET transform_null_in = 0;
SELECT id, has(['a', 'b'], v) FROM tab_lcn ORDER BY id;

SET transform_null_in = 1;
SELECT id, has(['a', 'b'], v) FROM tab_lcn ORDER BY id;

-- Confirm that FUNCTION in() does NOT appear in the plan for LowCardinality(Nullable) needle.
SET transform_null_in = 0;
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has(['a', 'b'], v) FROM tab_lcn
    ) t WHERE explain like '%FUNCTION in%';

SET transform_null_in = 1;
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has(['a', 'b'], v) FROM tab_lcn
    ) t WHERE explain like '%FUNCTION in%';

DROP TABLE tab_lcn;

-- Haystack with Nullable element type but no NULL values, e.g. Array(Nullable(UInt8)).
-- This currently has identical semantics to in(), but we bail out conservatively to keep
-- the pass robust against constant-folded inputs that may sneak NULLs in.
SET optimize_rewrite_has_to_in = 1;
SET transform_null_in = 0;
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toNullable(1), 2, 3], number) FROM numbers(5)
    ) t WHERE explain like '%FUNCTION in%';

-- Regression tests for type-compatibility guard. has() on a constant array compares raw
-- Field values, while in() converts the right-hand side to the left-hand side type. For
-- types whose Field representation has different semantic meaning (Date vs DateTime,
-- Enum vs String, IPv4 vs UInt32), the two diverge — the rewrite must not happen.

-- Date vs DateTime: has() returns 0 (the pair meets as DateTime, where the needle is midnight
-- and the element is 12:34:56), in() would return 1 (DateTime is converted to Date, which drops
-- the time of day). Verify has() result is preserved and that FUNCTION in() does not appear in
-- the plan.
SELECT has([toDateTime('2026-01-10 12:34:56')], toDate('2026-01-10'));
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toDateTime('2026-01-10 12:34:56')], materialize(toDate('2026-01-10')))
    ) t WHERE explain like '%FUNCTION in%';

-- Enum vs String: has() compares the label, so it returns 0 for '1', while in() converts '1' to the code 1 and would return 1.
SELECT has(['1', '2'], CAST('a' AS Enum8('a' = 1, 'b' = 2)));
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has(['1', '2'], materialize(CAST('a' AS Enum8('a' = 1, 'b' = 2))))
    ) t WHERE explain like '%FUNCTION in%';

-- IPv4 vs UInt32: in() throws on type mismatch, has() works. Rewrite would change behavior.
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toIPv4('1.2.3.4')], materialize(toUInt32(16909060)))
    ) t WHERE explain like '%FUNCTION in%';

-- Same-type case (Date vs Date): the rewrite is allowed.
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toDate('2026-01-10')], materialize(toDate('2026-01-10')))
    ) t WHERE explain like '%FUNCTION in%';

-- Native-integer cross-width (Array(UInt16) vs UInt32): the rewrite is allowed because both
-- sides reduce to a single numeric Field type and accurateEquals handles mixed widths.
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toUInt16(1), toUInt16(2)], materialize(toUInt32(1)))
    ) t WHERE explain like '%FUNCTION in%';

-- Floats are intentionally excluded from the cross-width fast-path. has() uses accurateEquals
-- where +0.0 == -0.0, while in() goes through a Set whose hash treats them as different raw
-- bit patterns. `has([0.0], -0.0)` is 1, but `-0.0 IN (0.0)` is 0 — the rewrite must not happen.
SELECT has([toFloat64(0.0)], materialize(toFloat64(-0.0)));
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toFloat64(0.0)], materialize(toFloat64(-0.0)))
    ) t WHERE explain like '%FUNCTION in%';
-- Even at the same float width, the rewrite is unsafe for the same +0.0/-0.0 reason.
SELECT has([toFloat32(0.0)], materialize(toFloat32(-0.0)));
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toFloat32(0.0)], materialize(toFloat32(-0.0)))
    ) t WHERE explain like '%FUNCTION in%';
-- BFloat16 must be excluded for the same reason. The early guard uses `isFloat` so
-- BFloat16 is covered alongside Float32/Float64. Without that, the rewrite would
-- flip `has([+0bf16], -0bf16)` from 1 to 0.
SELECT has([toBFloat16(0.0)], materialize(toBFloat16(-0.0)));
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT has([toBFloat16(0.0)], materialize(toBFloat16(-0.0)))
    ) t WHERE explain like '%FUNCTION in%';

-- Regression test for LowCardinality(non-nullable) needle: has() returns UInt8 but
-- `lc_col IN (...)` returns LowCardinality(UInt8), so a rewrite that kept the needle
-- LowCardinality would leave parent nodes (e.g. NOT, AND, equals) with a stale UInt8
-- expectation and trip a logical error. Found by fuzzer: `SELECT count() FROM t WHERE
-- NOT has(['abc', 'x9999'], p)` where p is LowCardinality(String).
DROP TABLE IF EXISTS tab_lc;

CREATE TABLE tab_lc
(
    id UInt32,
    p LowCardinality(String)
)
Engine = MergeTree
ORDER BY id;

INSERT INTO tab_lc VALUES (1, 'abc'), (2, 'def'), (3, 'x9999'), (4, 'ghi');

SET optimize_rewrite_has_to_in = 1;

SELECT COUNT(*) FROM tab_lc WHERE NOT has(['abc', 'x9999'], p);
SELECT COUNT(*) FROM tab_lc WHERE has(['abc', 'x9999'], p);

-- The rewrite happens, with the needle cast to its dictionary type: the two results above
-- are what proves the cast keeps the node UInt8 for the NOT parent.
SELECT COUNT(*) FROM (
    EXPLAIN actions=1,header=1 SELECT COUNT(*) FROM tab_lc WHERE NOT has(['abc', 'x9999'], p)
    ) t WHERE explain like '%FUNCTION in%';
SELECT toTypeName(has(['abc', 'x9999'], p)) FROM tab_lc LIMIT 1;

DROP TABLE tab_lc;

-- The rewrite changes the function name on the FunctionNode (has -> in) and swaps
-- argument node pointers. The output column header for the SELECT clause is fixed
-- during initial analysis (calculateFunctionProjectionName) BEFORE this pass runs
-- and stored on the QueryNode's projection_columns, so the visible header must still
-- be `has(<array>, <expr>)` after rewrite. Aliases on the FunctionNode and on each
-- argument travel with the (reused) nodes, so they must remain referenceable.

SET optimize_rewrite_has_to_in = 1;

-- Output column header without an explicit alias must read `has([1, 2, 3], number)`.
DESCRIBE (SELECT has([1, 2, 3], number) FROM numbers(1));

-- Explicit alias on the has() expression itself must be preserved.
DESCRIBE (SELECT has([1, 2, 3], number) AS h FROM numbers(1));

-- Aliases on the array and on the needle must show up in the projection name and
-- remain referenceable as separate columns in the same SELECT list.
SELECT [1, 2, 3] AS arr, 2 AS elem, has(arr, elem) FROM numbers(1) FORMAT TSVWithNames;

-- An alias introduced inside has() arguments must still be referenceable in the
-- same SELECT list after the rewrite swaps the argument positions.
SELECT has([1, 2, 3] AS arr2, materialize(2) AS elem2), arr2, elem2 FROM numbers(1) FORMAT TSVWithNames;

-- Alias on the has() expression must be usable in ORDER BY / GROUP BY / HAVING
-- after the rewrite (the FunctionNode is reused, so the alias travels with it).
SELECT has([1, 2, 3], number) AS h, count() FROM numbers(5) GROUP BY h ORDER BY h FORMAT TSVWithNames;
