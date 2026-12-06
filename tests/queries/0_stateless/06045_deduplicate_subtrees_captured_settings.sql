-- Two calls of one function built under different values of a setting it captures compute different values,
-- so a filter merge must not fold one onto the other. Calls built under the same settings are still merged.

-- A replica rebuilds the functions of a shipped plan fragment under the settings of one scope,
-- so with plan-based parallel replicas both calls get the same setting value there.
SET parallel_replicas_plan_based = 0;

DROP TABLE IF EXISTS t_dedup_captured;
DROP TABLE IF EXISTS t_dedup_captured_build;

CREATE TABLE t_dedup_captured (k UInt64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128;
INSERT INTO t_dedup_captured SELECT number, if(intDiv(number, 128) % 2 = 0, 'x,a,b', 'x,a') FROM numbers(2048);
CREATE TABLE t_dedup_captured_build (k UInt64, pad String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_dedup_captured_build SELECT number, 'y' FROM numbers(2048);

-- countMatches(s, 'a*') is 0 for no row with count_matches_stop_at_empty_match = 0 and for every row with 1
SELECT count() FROM
(
    SELECT * FROM
    (
        SELECT * FROM t_dedup_captured WHERE countMatches(s, 'a*') = 0
        SETTINGS count_matches_stop_at_empty_match = 1
    )
    WHERE countMatches(s, 'a*') = 0
    SETTINGS count_matches_stop_at_empty_match = 0
)
WHERE k >= 0;

-- The JOIN ON copy meets the subquery's copy in the filter merge that runs after join runtime filters are added
SELECT count()
FROM
(
    SELECT * FROM t_dedup_captured WHERE countMatches(s, 'a*') = 0
    SETTINGS count_matches_stop_at_empty_match = 1
) AS p
LEFT JOIN t_dedup_captured_build AS b ON p.k = b.k AND countMatches(p.s, 'a*') = 0
WHERE b.pad != ''
SETTINGS count_matches_stop_at_empty_match = 0, query_plan_convert_outer_join_to_inner_join = 1,
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, query_plan_join_swap_table = 0,
    join_algorithm = 'hash', use_query_condition_cache = 0;

-- Two countMatches nodes for two setting values, one when both scopes use the same value
SELECT countIf(explain LIKE '%FUNCTION countMatches(%') FROM
(
    EXPLAIN actions = 1
    SELECT count() FROM
    (
        SELECT * FROM
        (
            SELECT * FROM t_dedup_captured WHERE countMatches(s, 'a*') = 0
            SETTINGS count_matches_stop_at_empty_match = 1
        )
        WHERE countMatches(s, 'a*') = 0
        SETTINGS count_matches_stop_at_empty_match = 0
    )
    WHERE k >= 0
    SETTINGS explain_query_plan_default = 'legacy', optimize_move_to_prewhere = 0, query_plan_merge_filters = 1,
        query_plan_merge_expressions = 1, query_plan_filter_push_down = 1
);

SELECT countIf(explain LIKE '%FUNCTION countMatches(%') FROM
(
    EXPLAIN actions = 1
    SELECT count() FROM
    (
        SELECT * FROM
        (
            SELECT * FROM t_dedup_captured WHERE countMatches(s, 'a*') = 0
            SETTINGS count_matches_stop_at_empty_match = 0
        )
        WHERE countMatches(s, 'a*') = 0
        SETTINGS count_matches_stop_at_empty_match = 0
    )
    WHERE k >= 0
    SETTINGS explain_query_plan_default = 'legacy', optimize_move_to_prewhere = 0, query_plan_merge_filters = 1,
        query_plan_merge_expressions = 1, query_plan_filter_push_down = 1
);

DROP TABLE t_dedup_captured;
DROP TABLE t_dedup_captured_build;
