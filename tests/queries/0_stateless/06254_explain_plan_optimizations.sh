#!/usr/bin/env bash
# Tags: long
# Tag long: a run takes seconds, but the flaky check runs many copies at once, which pushes a run past 180s

# The `optimizations` option of `EXPLAIN PLAN` shows the plan as it is after the first N optimizations that change the plan
# as `EXPLAIN PLAN actions = 1` prints it. The fixed checks below do not depend on how many optimizations a query needs; the
# second part records the plans of N = 0, 1, 2, ... until the fully optimized plan and checks properties of the sequence of
# plans, so that a new optimization in the optimizer does not change the reference.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The plans of separate queries are compared, so the join order must not be random. With parallel replicas the plans depend
# on the cluster, and a read sent to the replicas is not checked for projections here.
SETTINGS="SET enable_analyzer = 1; SET explain_query_plan_default = 'legacy'; SET query_plan_max_optimizations_to_apply = 10000;
SET query_plan_optimize_join_order_randomize = 0; SET enable_parallel_replicas = 0;"

${CLICKHOUSE_CLIENT} <<EOF
${SETTINGS}

SELECT '-- 1 merges one pair of expressions';
EXPLAIN optimizations = 1 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3;

SELECT '-- the removal of redundant sortings counts as one optimization';
-- It runs first: 1 removes the sorting and merges no expression; without the removal, 1 merges a pair of expressions.
SELECT
    (SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number))),
    (SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number))),
    (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)))
        = (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)));
SELECT
    (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)
        SETTINGS query_plan_remove_redundant_sorting = 0))
    < (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)
        SETTINGS query_plan_remove_redundant_sorting = 0));

SELECT '-- the lowering of arrayJoin is the optimization after the removal of the sorting';
SELECT
    (SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN optimizations = 1
        SELECT sum(x) FROM (SELECT arrayJoin([number, number + 1]) AS x FROM (SELECT number FROM numbers(3) ORDER BY number)))),
    (SELECT countIf(explain LIKE '%ArrayJoin%') FROM (EXPLAIN optimizations = 1
        SELECT sum(x) FROM (SELECT arrayJoin([number, number + 1]) AS x FROM (SELECT number FROM numbers(3) ORDER BY number)))),
    (SELECT countIf(explain LIKE '%ArrayJoin%') FROM (EXPLAIN optimizations = 2
        SELECT sum(x) FROM (SELECT arrayJoin([number, number + 1]) AS x FROM (SELECT number FROM numbers(3) ORDER BY number))));

SELECT '-- the setting query_plan_max_optimizations_to_apply keeps its meaning: a large N shows the plan of EXPLAIN';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN optimizations = 1000 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3
        SETTINGS query_plan_max_optimizations_to_apply = 1))
    = (SELECT groupArray(explain) FROM (EXPLAIN SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3
        SETTINGS query_plan_max_optimizations_to_apply = 1));

SELECT '-- json = 1 writes the plan after N optimizations as one valid record';
SELECT count(), min(isValidJSON(explain)) FROM (EXPLAIN json = 1, optimizations = 1
    SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3);
SELECT
    (SELECT explain FROM (EXPLAIN json = 1, optimizations = 1
        SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3))
    != (SELECT explain FROM (EXPLAIN json = 1
        SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3));

EXPLAIN optimize = 0, optimizations = 1 SELECT 1; -- { serverError BAD_ARGUMENTS }
EXPLAIN fragments = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN tree = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN distributed = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN optimizations = -1 SELECT 1; -- { serverError INVALID_SETTING_VALUE }
EXPLAIN optimizations = 9223372036854775808 SELECT 1; -- { serverError INVALID_SETTING_VALUE }
EXPLAIN ESTIMATE optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS t_explain_plan_optimizations_merge;
DROP TABLE IF EXISTS t_explain_plan_optimizations;
DROP TABLE IF EXISTS t_explain_plan_optimizations_2;
DROP TABLE IF EXISTS t_explain_plan_optimizations_join;
DROP TABLE IF EXISTS t_explain_plan_optimizations_projection;
DROP TABLE IF EXISTS t_explain_plan_optimizations_plans;
-- Several granules, so that the analysis of the primary key selects some of them.
CREATE TABLE t_explain_plan_optimizations (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
INSERT INTO t_explain_plan_optimizations SELECT number, number FROM numbers(100);
CREATE TABLE t_explain_plan_optimizations_2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
INSERT INTO t_explain_plan_optimizations_2 SELECT number, number FROM numbers(100);
CREATE TABLE t_explain_plan_optimizations_join (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_explain_plan_optimizations_join SELECT number, number FROM numbers(10);
-- The optimization that considers the projection runs the analysis of the primary key, and may change nothing else.
CREATE TABLE t_explain_plan_optimizations_projection (k UInt64, v UInt64, PROJECTION p (SELECT * ORDER BY v))
    ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
INSERT INTO t_explain_plan_optimizations_projection SELECT number, number % 100 FROM numbers(10000);
CREATE TABLE t_explain_plan_optimizations_merge (k UInt64, v UInt64)
    ENGINE = Merge(currentDatabase(), '^t_explain_plan_optimizations(_2)?\$');
CREATE TABLE t_explain_plan_optimizations_plans (name String, n Int64, plan Array(String)) ENGINE = Memory;

SELECT '-- the optimization runs to the end, so an exception after the N-th optimization is thrown, as in EXPLAIN';
EXPLAIN optimizations = 1 SELECT v FROM t_explain_plan_optimizations WHERE k = 1
    SETTINGS force_optimize_projection = 1, optimize_use_projections = 1; -- { serverError PROJECTION_NOT_USED }
EOF

# The plans are recorded in batches of N, until a batch has the fully optimized plan and the plan of a larger N, which has
# fewer optimizations than N, so it is the same plan. A query that needs more optimizations than the bound fails the check
# that the full plan is reached.
BATCH=5
MAX_N=100
# -1 is the fully optimized plan, -2 the plan of `optimize = 0`. The names of the sets are random.
PLAN="groupArray(replaceRegexpAll(explain, '__set_[0-9_]+', '__set'))"

function record_plans
{
    local name=$1 query=$2 from=0 finished=0
    while [ "$finished" != 1 ] && [ "$from" -le "$MAX_N" ]; do
        finished=$(
            {
                echo "${SETTINGS}"
                if [ "$from" = 0 ]; then
                    echo "INSERT INTO t_explain_plan_optimizations_plans SELECT '$name', -1, $PLAN FROM (EXPLAIN actions = 1 $query);"
                    echo "INSERT INTO t_explain_plan_optimizations_plans SELECT '$name', -2, $PLAN FROM (EXPLAIN actions = 1, optimize = 0 $query);"
                fi
                for n in $(seq "$from" $((from + BATCH - 1))); do
                    echo "INSERT INTO t_explain_plan_optimizations_plans SELECT '$name', $n, $PLAN FROM (EXPLAIN actions = 1, optimizations = $n $query);"
                done
                echo "WITH (SELECT plan FROM t_explain_plan_optimizations_plans WHERE name = '$name' AND n = -1) AS full_plan
                    SELECT countIf(plan = full_plan) > 0 AND max(n) > minIf(n, plan = full_plan)
                    FROM t_explain_plan_optimizations_plans WHERE name = '$name' AND n >= 0;"
            } | ${CLICKHOUSE_CLIENT}
        )
        from=$((from + BATCH))
    done
}

# An exception at any N fails the test. A plan at an N past the full plan must be the plan of `EXPLAIN`: the snapshots taken
# during the optimization must not change it, e.g. by running the analysis of the primary key before its condition is known.
record_plans join "SELECT a.number, b.number FROM numbers(10) AS a INNER JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5
    SETTINGS enable_join_runtime_filters = 1"
record_plans join_mergetree "SELECT t.k, j.w FROM t_explain_plan_optimizations AS t INNER JOIN t_explain_plan_optimizations_join AS j ON t.k = j.k
    WHERE t.v > 3 ORDER BY t.k LIMIT 5"
record_plans in "SELECT number FROM numbers(10) WHERE number IN (SELECT number FROM numbers(3))"
record_plans in_primary_key "SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1)"
record_plans cte_primary_key "WITH c AS MATERIALIZED (SELECT a.number AS k FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5),
    r AS MATERIALIZED (SELECT k FROM t_explain_plan_optimizations WHERE k IN (SELECT k FROM c))
    SELECT * FROM r AS x, r AS y SETTINGS enable_materialized_cte = 1, use_index_for_in_with_subqueries = 1"
record_plans cte_prewhere "WITH c AS MATERIALIZED (SELECT a.number AS k FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5),
    r AS MATERIALIZED (SELECT k FROM t_explain_plan_optimizations WHERE v IN (SELECT k FROM c))
    SELECT * FROM r AS x, r AS y SETTINGS enable_materialized_cte = 1, use_index_for_in_with_subqueries = 0, optimize_move_to_prewhere = 1"
record_plans merge "SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5 ORDER BY k LIMIT 3"
record_plans merge_table "SELECT v FROM t_explain_plan_optimizations_merge WHERE _table = 't_explain_plan_optimizations' AND v = 3"
record_plans projection_analysis "SELECT * FROM t_explain_plan_optimizations_projection WHERE k > 5000 AND v = 3
    SETTINGS optimize_use_projections = 1"
record_plans aggregation_in_order "SELECT k, count() FROM t_explain_plan_optimizations GROUP BY k ORDER BY k LIMIT 10
    SETTINGS optimize_aggregation_in_order = 1"
record_plans window "SELECT k, sum(v) OVER (PARTITION BY v % 3 ORDER BY k) FROM t_explain_plan_optimizations ORDER BY k LIMIT 5"
record_plans distinct "SELECT DISTINCT v % 7 FROM (SELECT v FROM t_explain_plan_optimizations ORDER BY v) LIMIT 3"
record_plans top_k "SELECT k, v FROM (SELECT k, v FROM t_explain_plan_optimizations ORDER BY v LIMIT 3) WHERE k % 2 = 0"
record_plans union "SELECT * FROM (SELECT k FROM t_explain_plan_optimizations WHERE v = 1 UNION ALL SELECT k FROM t_explain_plan_optimizations WHERE v = 2)
    ORDER BY k LIMIT 4"
record_plans projection "SELECT v FROM t_explain_plan_optimizations WHERE k = 1"
record_plans count_primary_key "SELECT count() FROM t_explain_plan_optimizations WHERE k BETWEEN 10 AND 50"
record_plans prewhere "SELECT v FROM t_explain_plan_optimizations WHERE k > 50 AND v % 3 = 1"

${CLICKHOUSE_CLIENT} <<EOF
SELECT '-- every query: 0 is optimize = 0, each N up to the full plan changes the plan, the full plan is kept for every larger N';
WITH
    steps AS
    (
        SELECT p.name AS name, p.n AS n, p.plan = f.plan AS is_full, p.plan = z.plan AS is_unoptimized, p.plan = q.plan AS is_same_as_previous
        FROM t_explain_plan_optimizations_plans AS p
        INNER JOIN (SELECT name, plan FROM t_explain_plan_optimizations_plans WHERE n = -1) AS f ON p.name = f.name
        INNER JOIN (SELECT name, plan FROM t_explain_plan_optimizations_plans WHERE n = -2) AS z ON p.name = z.name
        LEFT JOIN (SELECT name, n + 1 AS n, plan FROM t_explain_plan_optimizations_plans WHERE n >= 0) AS q ON p.name = q.name AND p.n = q.n
        WHERE p.n >= 0
    ),
    first_full AS (SELECT name, minIf(n, is_full) AS k FROM steps GROUP BY name)
SELECT
    s.name,
    countIf(s.n = 0 AND s.is_unoptimized) = 1,
    countIf(s.is_full) > 0,
    countIf(s.n >= 1 AND s.n <= ff.k AND s.is_same_as_previous) = 0,
    countIf(s.n >= ff.k AND NOT s.is_full) = 0
FROM steps AS s INNER JOIN first_full AS ff ON s.name = ff.name
GROUP BY s.name
ORDER BY s.name;

SELECT '-- the snapshots do not run the analysis of the primary key: the full plan reads only the granules of its condition';
SELECT name, arrayStringConcat(arrayMap(x -> trimLeft(x), arrayFilter(x -> x LIKE '%Granules:%', plan)), ' ')
FROM t_explain_plan_optimizations_plans
WHERE (name, n) IN (SELECT name, max(n) FROM t_explain_plan_optimizations_plans GROUP BY name)
    AND name IN ('prewhere', 'count_primary_key', 'projection_analysis')
ORDER BY name;

SELECT '-- the snapshots do not build the plans of the tables of Merge: the full plan does not read the table that _table excludes';
SELECT countIf(x LIKE '%ReadFromMergeTree%') FROM t_explain_plan_optimizations_plans ARRAY JOIN plan AS x
WHERE (name, n) IN (SELECT name, max(n) FROM t_explain_plan_optimizations_plans GROUP BY name) AND name = 'merge_table';

SELECT '-- the join is still logical at some N, and physical before the full plan: N reaches into the second pass';
SELECT
    countIf(arrayExists(x -> x LIKE '%JoinLogical%', p.plan)) > 0,
    countIf(NOT arrayExists(x -> x LIKE '%JoinLogical%', p.plan) AND p.plan != f.plan) > 0
FROM t_explain_plan_optimizations_plans AS p
INNER JOIN (SELECT name, plan FROM t_explain_plan_optimizations_plans WHERE n = -1) AS f ON p.name = f.name
WHERE p.name = 'join' AND p.n >= 1;

SELECT '-- building the sets of IN and resolving the materialized CTEs is the last optimization';
WITH
    full_plans AS (SELECT name, plan FROM t_explain_plan_optimizations_plans WHERE n = -1),
    first_full AS
    (
        SELECT p.name AS name, minIf(p.n, p.plan = f.plan) AS k
        FROM t_explain_plan_optimizations_plans AS p INNER JOIN full_plans AS f ON p.name = f.name
        WHERE p.n >= 0
        GROUP BY p.name
    )
SELECT p.name, arrayExists(x -> x LIKE '%DelayedCreatingSets%' OR x LIKE '%DelayedMaterializingCTEs%', p.plan)
FROM t_explain_plan_optimizations_plans AS p INNER JOIN first_full AS ff ON p.name = ff.name
WHERE p.name IN ('in', 'cte_primary_key', 'cte_prewhere') AND p.n = ff.k - 1
ORDER BY p.name;
EOF

${CLICKHOUSE_CLIENT} <<EOF
DROP TABLE t_explain_plan_optimizations_plans;
DROP TABLE t_explain_plan_optimizations_merge;
DROP TABLE t_explain_plan_optimizations_projection;
DROP TABLE t_explain_plan_optimizations_join;
DROP TABLE t_explain_plan_optimizations_2;
DROP TABLE t_explain_plan_optimizations;
EOF
