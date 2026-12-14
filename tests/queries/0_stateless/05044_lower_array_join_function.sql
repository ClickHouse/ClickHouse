-- Lower an `arrayJoin` function into a real ARRAY JOIN step. Must never change results, so each case
-- compares the lowered plan with the function form (the legacy setting) and expects equality (1).

DROP TABLE IF EXISTS t_laj;
CREATE TABLE t_laj (id UInt64, a Array(String), b Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_laj VALUES (1, ['x', 'y'], ['p', 'q']), (2, [], ['z']), (3, ['m'], []);

-- single arrayJoin
SELECT (SELECT groupArray(e) FROM (SELECT arrayJoin(a) AS e FROM t_laj ORDER BY e))
     = (SELECT groupArray(e) FROM (SELECT arrayJoin(a) AS e FROM t_laj ORDER BY e) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);

-- two independent arrayJoins compose as a cross product
SELECT (SELECT count() FROM (SELECT arrayJoin(a) AS x, arrayJoin(b) AS y FROM t_laj))
     = (SELECT count() FROM (SELECT arrayJoin(a) AS x, arrayJoin(b) AS y FROM t_laj) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);

-- empty arrays produce zero rows (inner semantics), preserved
SELECT (SELECT groupArray((id, x)) FROM (SELECT id, arrayJoin(a) AS x FROM t_laj ORDER BY id, x))
     = (SELECT groupArray((id, x)) FROM (SELECT id, arrayJoin(a) AS x FROM t_laj ORDER BY id, x) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);

-- WHERE on the arrayJoined column
SELECT (SELECT groupArray(x) FROM (SELECT arrayJoin(a) AS x FROM t_laj WHERE x = 'x' ORDER BY x))
     = (SELECT groupArray(x) FROM (SELECT arrayJoin(a) AS x FROM t_laj WHERE x = 'x' ORDER BY x) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);

-- with the setting on the function form becomes a real ArrayJoin step
SELECT countIf(explain LIKE '%ArrayJoin%') > 0 FROM (EXPLAIN SELECT arrayJoin(a) AS x FROM t_laj SETTINGS serialize_query_plan = 0);

-- and the step 1 filter fusion then applies to the lowered step
SELECT countIf(explain LIKE '%Element filter%') > 0 FROM (EXPLAIN actions = 1 SELECT arrayJoin(a) AS x FROM t_laj WHERE x = 'x' SETTINGS serialize_query_plan = 0);

-- #112241 headline: three independent arrayJoins, one per-array filter each. Each array is filtered before
-- its expansion - every element filter fuses into its own lowered step.
DROP TABLE IF EXISTS t_cart;
CREATE TABLE t_cart (A Array(String), B Array(String), C Array(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_cart VALUES (['a', 'X-A'], ['b', 'X-B'], ['c', 'X-C']), (['a'], ['b'], ['c']);
SELECT (SELECT count() FROM (SELECT arrayJoin(A) AS a, arrayJoin(B) AS b, arrayJoin(C) AS c FROM t_cart WHERE a = 'X-A' AND b = 'X-B' AND c = 'X-C'))
     = (SELECT count() FROM (SELECT arrayJoin(A) AS a, arrayJoin(B) AS b, arrayJoin(C) AS c FROM t_cart WHERE a = 'X-A' AND b = 'X-B' AND c = 'X-C') SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);
SELECT countIf(explain LIKE '%Element filter%') = 3 FROM (EXPLAIN actions = 1 SELECT arrayJoin(A) AS a, arrayJoin(B) AS b, arrayJoin(C) AS c FROM t_cart WHERE a = 'X-A' AND b = 'X-B' AND c = 'X-C' SETTINGS serialize_query_plan = 0, query_plan_merge_filters = 1);
DROP TABLE t_cart;

-- the array argument is reused above the join: the lowered step must forward the already-computed column,
-- not demand a fresh one (regression: `Not found column arraySort(a)`).
DROP TABLE IF EXISTS t_reuse;
CREATE TABLE t_reuse (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_reuse VALUES ([3, 1, 2]), ([5]);
SELECT (SELECT groupArray((x, l)) FROM (SELECT arrayJoin(arraySort(a)) AS x, length(arraySort(a)) AS l FROM t_reuse ORDER BY x))
     = (SELECT groupArray((x, l)) FROM (SELECT arrayJoin(arraySort(a)) AS x, length(arraySort(a)) AS l FROM t_reuse ORDER BY x) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);
DROP TABLE t_reuse;

-- rand() is drawn once per output row, like with the ARRAY JOIN clause; the setting restores one draw per source row
SELECT (SELECT count(DISTINCT r) FROM (SELECT arrayJoin([1, 2, 3]) AS e, rand() AS r FROM numbers(2))) = 6;
SELECT (SELECT count(DISTINCT r) FROM (SELECT arrayJoin([1, 2, 3]) AS e, rand() AS r FROM numbers(2)) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1) <= 2;

-- a WHERE with rand() next to the arrayJoin lowers as well
SELECT countIf(explain LIKE '%ArrayJoin (ARRAY JOIN)%') > 0 FROM (EXPLAIN SELECT arrayJoin([1, 2, 3]) AS e FROM numbers(2) WHERE e > 0 AND rand() % 2 = 0 SETTINGS serialize_query_plan = 0);
-- but a deterministic filter over the same arrayJoin still lowers
SELECT countIf(explain LIKE '%ArrayJoin (ARRAY JOIN)%') > 0 FROM (EXPLAIN SELECT arrayJoin([1, 2, 3]) AS e FROM numbers(2) WHERE e > 1 SETTINGS serialize_query_plan = 0);
-- an unused element still multiplies the rows, and the join still lowers
SELECT (SELECT count() FROM (SELECT arrayJoin([1, 2, 3]) FROM numbers(4)))
     = (SELECT count() FROM (SELECT arrayJoin([1, 2, 3]) FROM numbers(4)) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);
SELECT countIf(explain LIKE '%ArrayJoin (ARRAY JOIN)%') > 0 FROM (EXPLAIN SELECT count() FROM (SELECT arrayJoin([1, 2, 3]) FROM numbers(4)) SETTINGS serialize_query_plan = 0);

-- the raw array input is reused above the join under a distinct name: the passenger stays an array
SELECT (SELECT groupArray((l, e)) FROM (SELECT length(a) AS l, arrayJoin(a) AS e FROM t_laj ORDER BY e))
     = (SELECT groupArray((l, e)) FROM (SELECT length(a) AS l, arrayJoin(a) AS e FROM t_laj ORDER BY e) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);

-- independent arrayJoins keep their nesting: the first one written is the outer loop
SELECT (SELECT groupArray((a, b)) FROM (SELECT arrayJoin([1, 2]) AS a, arrayJoin([10, 20]) AS b))
     = (SELECT groupArray((a, b)) FROM (SELECT arrayJoin([1, 2]) AS a, arrayJoin([10, 20]) AS b) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);
SELECT (SELECT groupArray((a, b, c)) FROM (SELECT arrayJoin([1, 2]) AS a, arrayJoin([10, 20]) AS b, arrayJoin([100, 200]) AS c))
     = (SELECT groupArray((a, b, c)) FROM (SELECT arrayJoin([1, 2]) AS a, arrayJoin([10, 20]) AS b, arrayJoin([100, 200]) AS c) SETTINGS legacy_array_join_function_nondeterministic_evaluation = 1);
-- and pin the order itself
SELECT groupArray((a, b)) FROM (SELECT arrayJoin([1, 2]) AS a, arrayJoin([10, 20]) AS b);

DROP TABLE t_laj;
