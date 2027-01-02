-- Tags: no-replicated-database
-- no-replicated-database: hypothetical objects are session-scoped and not replicated

-- A real `ADD PROJECTION` analyzes the stored projection with the global settings, so `countDistinct` in it is
-- `uniqExact` regardless of the session `count_distinct_implementation`. A hypothetical projection must be built
-- the same way: otherwise `EXPLAIN WHATIF` reports a benefit of a projection that cannot serve the query.

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS t_hyp_proj;
CREATE TABLE t_hyp_proj (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
INSERT INTO t_hyp_proj SELECT number % 5, number FROM numbers(10000);

CREATE HYPOTHETICAL PROJECTION p ON t_hyp_proj (SELECT k, countDistinct(v) GROUP BY k);

SELECT 'default count_distinct_implementation';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k, countDistinct(v) FROM t_hyp_proj GROUP BY k) WHERE startsWith(trim(explain), 'status:');

DROP HYPOTHETICAL PROJECTION p ON t_hyp_proj;

SET count_distinct_implementation = 'uniq';
CREATE HYPOTHETICAL PROJECTION p ON t_hyp_proj (SELECT k, countDistinct(v) GROUP BY k);

SELECT 'count_distinct_implementation = uniq';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k, countDistinct(v) FROM t_hyp_proj GROUP BY k) WHERE startsWith(trim(explain), 'status:');

-- The real projection agrees: it stores `uniqExact` states and does not serve the query.
ALTER TABLE t_hyp_proj ADD PROJECTION r (SELECT k, countDistinct(v) GROUP BY k);
ALTER TABLE t_hyp_proj MATERIALIZE PROJECTION r SETTINGS mutations_sync = 2;
SELECT k, countDistinct(v) FROM t_hyp_proj GROUP BY k ORDER BY k SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_hyp_proj;
