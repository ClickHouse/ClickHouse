-- the writer counts an aggregate state inside a `Tuple` as serialized, the size of a row counts only its fixed part
-- so the widest row does not show that each block of the writer gives the same granules
-- the twin table has the projection materialized and shows the read that the optimizer selects

-- fixed sorting key direction: a descending key gives the base table one more mark
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0;

CREATE TABLE t_est (a UInt64, b UInt64, s String, t Tuple(st AggregateFunction(uniqExact, UInt64))) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 100000, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
        use_const_adaptive_granularity = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = '';
CREATE TABLE t_real AS t_est;
ALTER TABLE t_real ADD PROJECTION p_b (SELECT a, b, s, t ORDER BY b);
INSERT INTO t_est SELECT number, number % 100, repeat('x', number % 7),
    tuple(arrayReduce('uniqExactState', range(toUInt64(if(number % 50 = 0, 50000, 1))))) FROM numbers(3000);
INSERT INTO t_real SELECT number, number % 100, repeat('x', number % 7),
    tuple(arrayReduce('uniqExactState', range(toUInt64(if(number % 50 = 0, 50000, 1))))) FROM numbers(3000);

CREATE HYPOTHETICAL PROJECTION p_b ON t_est (SELECT a, b, s, t ORDER BY b);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT a, b, s, t FROM t_est WHERE b < 10 AND a < 300)
WHERE match(line, '^(Baseline|With |marks:|marks_span:|verdict:)');
SELECT if(countIf(explain LIKE '%ReadFromMergeTree (p_b)%') > 0, 'real: from the projection', 'real: from the base table')
FROM (EXPLAIN SELECT a, b, s, t FROM t_real WHERE b < 10 AND a < 300);
SELECT 'real forced: ' || replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN indexes = 1, projections = 1 SELECT a, b, s, t FROM t_real WHERE b < 10 AND a < 300 SETTINGS force_optimize_projection = 1)
WHERE match(trim(explain), '^Granules:');

DROP TABLE t_est;
DROP TABLE t_real;
