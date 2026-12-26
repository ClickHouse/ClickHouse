-- a part with adaptive marks ends its primary key index with the key of its last row, so a filter above that key reads no mark of the part
-- the twin table has the projection materialized and shows the read that the optimizer selects

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;
-- the statistics would drop the part with the smaller keys before the projection analysis
SET use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_adaptive;
DROP TABLE IF EXISTS t_adaptive_real;
DROP TABLE IF EXISTS t_fixed;
DROP TABLE IF EXISTS t_fixed_real;

CREATE TABLE t_adaptive (a UInt64, k UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_adaptive_real AS t_adaptive;
ALTER TABLE t_adaptive_real ADD PROJECTION p (SELECT a, k ORDER BY k);

-- a part with fixed granularity has no final mark
CREATE TABLE t_fixed (a UInt64, k UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_fixed_real AS t_fixed;
ALTER TABLE t_fixed_real ADD PROJECTION p (SELECT a, k ORDER BY k);

-- the cases need the two parts, the filter is above each key of the first part
SYSTEM STOP MERGES t_adaptive;
SYSTEM STOP MERGES t_adaptive_real;
SYSTEM STOP MERGES t_fixed;
SYSTEM STOP MERGES t_fixed_real;
INSERT INTO t_adaptive SELECT number, number FROM numbers(1000);
INSERT INTO t_adaptive SELECT number + 100000, number + 100000 FROM numbers(1000);
INSERT INTO t_adaptive_real SELECT number, number FROM numbers(1000);
INSERT INTO t_adaptive_real SELECT number + 100000, number + 100000 FROM numbers(1000);
INSERT INTO t_fixed SELECT number, number FROM numbers(1000);
INSERT INTO t_fixed SELECT number + 100000, number + 100000 FROM numbers(1000);
INSERT INTO t_fixed_real SELECT number, number FROM numbers(1000);
INSERT INTO t_fixed_real SELECT number + 100000, number + 100000 FROM numbers(1000);

CREATE HYPOTHETICAL PROJECTION p ON t_adaptive (SELECT a, k ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p ON t_fixed (SELECT a, k ORDER BY k);

SELECT '-- adaptive marks';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT a FROM t_adaptive WHERE k = 100500)
WHERE match(line, '^(With |marks:|rows:|verdict:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows'
FROM (EXPLAIN ESTIMATE SELECT a FROM t_adaptive_real WHERE k = 100500);

SELECT '-- fixed granularity';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT a FROM t_fixed WHERE k = 100500)
WHERE match(line, '^(With |marks:|rows:|verdict:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows'
FROM (EXPLAIN ESTIMATE SELECT a FROM t_fixed_real WHERE k = 100500);

-- the part of an aggregate projection ends with the final mark too
DROP TABLE IF EXISTS t_aggregate;
DROP TABLE IF EXISTS t_aggregate_real;
CREATE TABLE t_aggregate AS t_adaptive;
CREATE TABLE t_aggregate_real AS t_adaptive;
ALTER TABLE t_aggregate_real ADD PROJECTION p (SELECT k, count() GROUP BY k);
SYSTEM STOP MERGES t_aggregate;
SYSTEM STOP MERGES t_aggregate_real;
INSERT INTO t_aggregate SELECT number, number FROM numbers(1000);
INSERT INTO t_aggregate SELECT number + 100000, number + 100000 FROM numbers(1000);
INSERT INTO t_aggregate_real SELECT number, number FROM numbers(1000);
INSERT INTO t_aggregate_real SELECT number + 100000, number + 100000 FROM numbers(1000);
CREATE HYPOTHETICAL PROJECTION p ON t_aggregate (SELECT k, count() GROUP BY k);

SELECT '-- adaptive marks, aggregate projection';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT k, count() FROM t_aggregate WHERE k = 100500 GROUP BY k)
WHERE match(line, '^(With |marks:|rows:|verdict:)');
SELECT 'real: ' || toString(marks) || ' marks, ' || toString(rows) || ' rows'
FROM (EXPLAIN ESTIMATE SELECT k, count() FROM t_aggregate_real WHERE k = 100500 GROUP BY k);

DROP TABLE t_aggregate;
DROP TABLE t_aggregate_real;
DROP TABLE t_adaptive;
DROP TABLE t_adaptive_real;
DROP TABLE t_fixed;
DROP TABLE t_fixed_real;
