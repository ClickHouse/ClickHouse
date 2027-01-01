-- a part with adaptive marks ends its primary key index with the key of its last row, so a filter above that key reads no mark of the part
-- each twin table has the projection materialized and shows the read that the optimizer selects

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;
-- the statistics would drop the part with the smaller keys before the projection analysis
SET use_statistics_for_part_pruning = 0;

-- one part for each partition, the filter is above each key of the first part
CREATE TABLE t_adaptive (a UInt64, k UInt64) ENGINE = MergeTree ORDER BY a PARTITION BY a >= 100000
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_adaptive_real AS t_adaptive;
CREATE TABLE t_aggregate AS t_adaptive;
CREATE TABLE t_aggregate_real AS t_adaptive;
-- a part with fixed granularity has no final mark
CREATE TABLE t_fixed (a UInt64, k UInt64) ENGINE = MergeTree ORDER BY a PARTITION BY a >= 100000
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_fixed_real AS t_fixed;

ALTER TABLE t_adaptive_real ADD PROJECTION p (SELECT a, k ORDER BY k);
ALTER TABLE t_fixed_real ADD PROJECTION p (SELECT a, k ORDER BY k);
ALTER TABLE t_aggregate_real ADD PROJECTION p (SELECT k, count() GROUP BY k);
CREATE HYPOTHETICAL PROJECTION p ON t_adaptive (SELECT a, k ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p ON t_fixed (SELECT a, k ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p ON t_aggregate (SELECT k, count() GROUP BY k);

INSERT INTO t_adaptive SELECT number + 99000 * (number >= 1000) AS a, a FROM numbers(2000);
INSERT INTO t_adaptive_real SELECT * FROM t_adaptive;
INSERT INTO t_fixed SELECT * FROM t_adaptive;
INSERT INTO t_fixed_real SELECT * FROM t_adaptive;
INSERT INTO t_aggregate SELECT * FROM t_adaptive;
INSERT INTO t_aggregate_real SELECT * FROM t_adaptive;

SELECT '-- adaptive marks';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line FROM (EXPLAIN WHATIF SELECT a FROM t_adaptive WHERE k = 100500) WHERE match(line, '^(With |marks:|rows:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows' FROM (EXPLAIN ESTIMATE SELECT a FROM t_adaptive_real WHERE k = 100500);

SELECT '-- fixed granularity';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line FROM (EXPLAIN WHATIF SELECT a FROM t_fixed WHERE k = 100500) WHERE match(line, '^(With |marks:|rows:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows' FROM (EXPLAIN ESTIMATE SELECT a FROM t_fixed_real WHERE k = 100500);

SELECT '-- adaptive marks, aggregate projection';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line FROM (EXPLAIN WHATIF SELECT k, count() FROM t_aggregate WHERE k = 100500 GROUP BY k) WHERE match(line, '^(With |marks:|rows:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows' FROM (EXPLAIN ESTIMATE SELECT k, count() FROM t_aggregate_real WHERE k = 100500 GROUP BY k);

DROP TABLE t_adaptive, t_adaptive_real, t_fixed, t_fixed_real, t_aggregate, t_aggregate_real;
