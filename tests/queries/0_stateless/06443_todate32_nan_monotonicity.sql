SET parallel_replicas_local_plan = 1, explain_query_plan_default = 'legacy';
SET use_statistics_for_part_pruning = 0, use_query_condition_cache = 0, optimize_trivial_count_query = 1;

DROP TABLE IF EXISTS t_date32_nan;
CREATE TABLE t_date32_nan (ts Float64) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_date32_nan VALUES (1700000000), (1720000000), (nan);
SELECT count() FROM t_date32_nan WHERE toDate32(ts) >= '2024-01-01';
SELECT count() FROM t_date32_nan WHERE toDate32(ts) < '2024-01-01';

-- Finite timestamp ranges can still be pruned.
TRUNCATE TABLE t_date32_nan;
INSERT INTO t_date32_nan VALUES (1700000000), (1720000000);
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_date32_nan WHERE toDate32(ts) < '2000-01-01')
WHERE explain LIKE '%Granules: 0/%';
DROP TABLE t_date32_nan;

-- A trailing `NULL` hides the `NaN` from the primary index.
CREATE TABLE t_date32_nan (ts Nullable(Float64)) ENGINE = MergeTree ORDER BY ts SETTINGS allow_nullable_key = 1;
INSERT INTO t_date32_nan VALUES (1700000000), (1720000000), (nan), (NULL);
SELECT count() FROM t_date32_nan WHERE toDate32(ts) < '2000-01-01';
SELECT count() FROM t_date32_nan WHERE toDate(ts) < '2000-01-01'; -- { serverError CANNOT_CONVERT_TYPE }
DROP TABLE t_date32_nan;
