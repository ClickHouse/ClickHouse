-- `filterResultForMatchedRows` in src/Processors/QueryPlan/Optimizations/convertAnyJoinToSemiOrAntiJoin.cpp
-- decides at plan time what the WHERE filter above an ANY JOIN evaluates to for the matched rows. When the
-- answer is TRUE the optimizer drops the filter after the SEMI rewrite, when it is FALSE it rewrites the
-- join to ANTI; only UNKNOWN keeps both the ANY JOIN and the filter. Two inputs must lead to UNKNOWN,
-- per the comments at convertAnyJoinToSemiOrAntiJoin.cpp:25-30 and :46-47:
--   * a function that is not deterministic within one query (`rand`) in the pre-join actions, because one
--     plan-time evaluation cannot stand in for the per-row result (`now` is deterministic in one query and
--     must NOT trip the guard);
--   * `assumeNotNull` in the filter, which at runtime reads the value stored under the null map: the
--     conjunct carrying it is dropped from the plan-time decision and only the other conjuncts decide.
-- Each case is asserted twice: the rows of the query, and the plan fact that flips if the guard regresses
-- (the filter step survives / the join stays ANY), next to a control that differs in one token only and
-- where the optimizer is allowed to act. Sibling tests of this optimization: 04104, 04305, 04340.

DROP TABLE IF EXISTS t_left_06413;
DROP TABLE IF EXISTS t_matched_06413;
DROP TABLE IF EXISTS t_right_06413;

CREATE TABLE t_left_06413    (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_matched_06413 (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_right_06413   (a UInt64, c UInt64) ENGINE = MergeTree ORDER BY a;

-- One right row per key, so ANY has a single candidate and no result depends on the read order.
INSERT INTO t_left_06413    VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO t_matched_06413 VALUES (1, 10), (2, 20);
INSERT INTO t_right_06413   VALUES (1, 100), (2, 200);

-- The runner randomizes `query_plan_convert_any_join_to_semi_or_anti_join` and `query_plan_merge_filters`;
-- pin them, and the other filter transforms and the join swap, so that the filter stays directly above the
-- ANY JOIN and the optimization under test runs at all.
SET query_plan_convert_any_join_to_semi_or_anti_join = 1;
SET query_plan_filter_push_down = 0, query_plan_split_filter = 0, query_plan_merge_filters = 0;
SET query_plan_join_swap_table = 'false';
-- The runner also randomizes `query_plan_optimize_join_order_randomize`; a reordered join moves the
-- `rand()` condition out of the pre-join actions of the right side, so pin it and the join order limit
-- (both at their default) next to the join swap.
SET query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 10;
-- A join runtime filter (the runner randomizes `join_runtime_filter_min_probe_rows` down to 0) rewrites
-- the right side as well and hides the guard; switch the feature off.
SET enable_join_runtime_filters = 0;

SELECT '-- rand() in the join expression: rows';
-- `c` is 100 or 200 and `rand() % 100` is at most 99, so the join condition holds for every pair and the
-- answer is the ANY LEFT JOIN of the matched keys. Key 3 has no match, so `flag` is 0 there and the filter
-- removes it; no asserted value depends on what `rand()` returned.
SELECT a, b, c
FROM t_left_06413 ANY LEFT JOIN (SELECT a, c, 1 AS flag FROM t_right_06413) AS rr
    ON t_left_06413.a = rr.a AND rr.c >= rand() % 100
WHERE flag
ORDER BY a;

SELECT '-- rand() in the join expression: filter step kept (1) and join (semi)';
-- `flag` is a pre-join constant and the filter is the bare column, so a plan-time TRUE would let the
-- optimizer drop the filter step. The guard answers UNKNOWN instead, so the step must still be there.
-- Asserted as presence, not as a count: with plan-based parallel replicas the EXPLAIN output carries the
-- plan fragment of `ReadFromParallelReplicas` next to the local plan, and the step then appears twice.
SELECT countIf(explain LIKE '%Filter (WHERE)%') > 0, countIf(explain LIKE '%Strictness: semi%') > 0
FROM (
    EXPLAIN SELECT a, b, c
    FROM t_left_06413 ANY LEFT JOIN (SELECT a, c, 1 AS flag FROM t_right_06413) AS rr
        ON t_left_06413.a = rr.a AND rr.c >= rand() % 100
    WHERE flag
);

SELECT '-- control, now() instead of rand(): filter step dropped (0) and join (semi)';
-- `now()` is deterministic within one query, the guard does not fire, the decision is TRUE and the filter
-- step is gone. Same rows as above, and `toUnixTimestamp(now()) % 100` is at most 99 as well.
SELECT countIf(explain LIKE '%Filter (WHERE)%') > 0, countIf(explain LIKE '%Strictness: semi%') > 0
FROM (
    EXPLAIN SELECT a, b, c
    FROM t_left_06413 ANY LEFT JOIN (SELECT a, c, 1 AS flag FROM t_right_06413) AS rr
        ON t_left_06413.a = rr.a AND rr.c >= toUnixTimestamp(now()) % 100
    WHERE flag
);
SELECT a, b, c
FROM t_left_06413 ANY LEFT JOIN (SELECT a, c, 1 AS flag FROM t_right_06413) AS rr
    ON t_left_06413.a = rr.a AND rr.c >= toUnixTimestamp(now()) % 100
WHERE flag
ORDER BY a;

SELECT '-- assumeNotNull over a pre-join constant: rows';
-- Every left key is matched here, so no row reads a value from under a null map. `nc` is 3, the conjunct
-- `assumeNotNull(nc) > 5` is false for both rows and `> 2` is true for both, which is the per-row answer.
SELECT count()
FROM t_matched_06413 ANY LEFT JOIN (SELECT a, c, CAST(3, 'Nullable(UInt8)') AS nc FROM t_right_06413) AS rr
    USING (a)
WHERE assumeNotNull(nc) > 5 AND c < 1000;
SELECT count()
FROM t_matched_06413 ANY LEFT JOIN (SELECT a, c, CAST(3, 'Nullable(UInt8)') AS nc FROM t_right_06413) AS rr
    USING (a)
WHERE assumeNotNull(nc) > 2 AND c < 1000;

SELECT '-- assumeNotNull over a pre-join constant: join stays any (1) and not anti (0)';
-- Dropping the `assumeNotNull` conjunct leaves `c < 1000`, which is an input and therefore UNKNOWN, so the
-- whole decision is UNKNOWN. Folding the dropped conjunct instead would give FALSE (3 > 5) and rewrite the
-- join to ANTI, which would hand back the not matched rows of the left table.
SELECT countIf(explain LIKE '%Strictness: any%') > 0, countIf(explain LIKE '%Strictness: anti%') > 0
FROM (
    EXPLAIN SELECT count()
    FROM t_matched_06413
    ANY LEFT JOIN (SELECT a, c, CAST(3, 'Nullable(UInt8)') AS nc FROM t_right_06413) AS rr USING (a)
    WHERE assumeNotNull(nc) > 5 AND c < 1000
);

DROP TABLE t_left_06413;
DROP TABLE t_matched_06413;
DROP TABLE t_right_06413;
