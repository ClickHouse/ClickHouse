-- Random settings limits: optimize_use_projections=(1, None)

-- only the second part has the projection, so the optimizer reads it from p_b and the first part from the base table:
-- EXPLAIN WHATIF reports the baseline of both reads, and it does not estimate a candidate for such a read

DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t2;
INSERT INTO t2 SELECT number, number % 100, number FROM numbers(10000);
ALTER TABLE t2 ADD PROJECTION p_b (SELECT * ORDER BY b);
INSERT INTO t2 SELECT number, number % 100, number FROM numbers(10000, 10000);

CREATE HYPOTHETICAL INDEX i ON t2 (c) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42;
DROP HYPOTHETICAL INDEX i ON t2;

CREATE HYPOTHETICAL PROJECTION p_c ON t2 (SELECT * ORDER BY c);
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42;

-- two reads of the table still fail: one read from p_b and one from the base table, and two reads of the base table
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT * FROM t2 WHERE a < 100; -- { serverError NOT_IMPLEMENTED }
EXPLAIN WHATIF SELECT * FROM t2 AS x JOIN t2 AS y ON x.a = y.a WHERE x.a < 100; -- { serverError NOT_IMPLEMENTED }

-- a materialized CTE that the query reads twice gets its plan during optimization, so one read becomes two here too:
-- the read of t2 from p_b and the read of another table
DROP TABLE IF EXISTS t3;
CREATE TABLE t3 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t3 SELECT number FROM numbers(100);
SET enable_materialized_cte = 1;
EXPLAIN WHATIF WITH c AS MATERIALIZED (SELECT x FROM t3) SELECT a FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT x FROM c UNION ALL SELECT x FROM c; -- { serverError NOT_IMPLEMENTED }
-- or the read of t2 from p_b and the read of the base table of t2 in the CTE
EXPLAIN WHATIF WITH c AS MATERIALIZED (SELECT a FROM t2 WHERE a < 100) SELECT a FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT a FROM c UNION ALL SELECT a FROM c; -- { serverError NOT_IMPLEMENTED }
-- or both reads are in the CTE, and the query reads nothing else
EXPLAIN WHATIF WITH c AS MATERIALIZED (SELECT a FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT a FROM t2 WHERE a < 100) SELECT * FROM c AS x JOIN c AS y ON x.a = y.a; -- { serverError NOT_IMPLEMENTED }

-- a TimeSeries table gets the read of its inner table during optimization too: the read of t2 from p_b and that read
SET allow_experimental_time_series_table = 1;
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('42', map(), [(toDateTime64(100, 3), 10.)]);
EXPLAIN WHATIF SELECT toString(a) FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT metric_name FROM ts; -- { serverError NOT_IMPLEMENTED }
-- or both reads are in an `IN` subquery, and the query reads no table outside it
SET rewrite_in_to_join = 0;
EXPLAIN WHATIF SELECT 1 WHERE '42' IN (SELECT toString(a) FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT metric_name FROM ts); -- { serverError NOT_IMPLEMENTED }

-- the `minmax_count` projection removes the read of t3 during optimization, and the reads to estimate become the two reads of t2 in the `IN` subquery
SET optimize_use_implicit_projections = 1;
EXPLAIN WHATIF SELECT max(x) FROM t3 HAVING max(x) IN (SELECT a FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT a FROM t2 WHERE a < 100); -- { serverError NOT_IMPLEMENTED }

-- an `IN` subquery that reads another table does not change the split read of t2
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42 AND b IN (SELECT x FROM t3) AND b IN (SELECT toUInt64(metric_name) FROM ts);

-- a correlated subquery gets a copy of the read during optimization: two real reads of one part, one of them from p
DROP TABLE IF EXISTS t4;
CREATE TABLE t4 (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b)) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0;
INSERT INTO t4 SELECT number, number % 100 FROM numbers(10000);
CREATE HYPOTHETICAL INDEX i ON t4 (a) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT a FROM t4 WHERE EXISTS (SELECT 1 WHERE t4.b = 42) SETTINGS correlated_subqueries_use_in_memory_buffer = 0; -- { serverError NOT_IMPLEMENTED }

-- the read from the projection does not use the forced index of the base table, so the query fails, and EXPLAIN WHATIF too
DROP TABLE IF EXISTS t5;
CREATE TABLE t5 (a UInt64, b UInt64, c UInt64, INDEX ic c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t5;
INSERT INTO t5 SELECT number, number % 100, number FROM numbers(1000);
ALTER TABLE t5 ADD PROJECTION p (SELECT * ORDER BY b);
INSERT INTO t5 SELECT number, number % 100, number FROM numbers(1000, 1000);
EXPLAIN WHATIF SELECT * FROM t5 WHERE b = 42 AND c > 5 SETTINGS force_data_skipping_indices = 'ic'; -- { serverError INDEX_NOT_USED }

-- a read has the settings of its own SELECT, not the ones of the query around it
CREATE HYPOTHETICAL INDEX i5 ON t5 (a) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT * FROM (SELECT * FROM t5 WHERE b = 42 AND c > 5 SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'ic') SETTINGS use_skip_indexes = 0; -- { serverError INDEX_NOT_USED }
EXPLAIN WHATIF SELECT * FROM (SELECT * FROM t5 WHERE b = 42 AND c > 5 SETTINGS use_skip_indexes = 0, force_data_skipping_indices = 'ic') SETTINGS use_skip_indexes = 1;

-- only the read of the `IN` subquery has the forced index: the first subquery uses it, the second one does not
DROP TABLE IF EXISTS t6;
CREATE TABLE t6 (a UInt64, b UInt64, c UInt64, INDEX ic c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t6 SELECT number, number % 100, number FROM numbers(1000);
EXPLAIN WHATIF SELECT * FROM t5 WHERE b = 42 AND c > 5 AND b IN (SELECT a FROM t6 WHERE a < 500 AND c > 1 SETTINGS force_data_skipping_indices = 'ic');
EXPLAIN WHATIF SELECT * FROM t5 WHERE b = 42 AND c > 5 AND b IN (SELECT a FROM t6 WHERE a < 500 SETTINGS force_data_skipping_indices = 'ic'); -- { serverError INDEX_NOT_USED }
-- the hypothetical index of another table
EXPLAIN WHATIF SELECT * FROM t5 WHERE b = 42 AND c > 5 AND b IN (SELECT a FROM t6 WHERE a < 500 SETTINGS force_data_skipping_indices = 'i5'); -- { serverError INDEX_NOT_USED }

-- the same for the read of a table without a projection
CREATE HYPOTHETICAL INDEX i6 ON t6 (b) TYPE minmax GRANULARITY 1;
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM (SELECT * FROM t6 WHERE b = 42 SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'i6') SETTINGS use_skip_indexes = 0) WHERE explain LIKE '  status:%';
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM (SELECT * FROM t6 WHERE b = 42 SETTINGS use_skip_indexes = 0, force_data_skipping_indices = 'i6') SETTINGS use_skip_indexes = 1) WHERE explain LIKE '  status:%' OR explain LIKE '  reason:%';
EXPLAIN WHATIF SELECT * FROM (SELECT * FROM t6 WHERE c > 5 SETTINGS force_data_skipping_indices = 'i6'); -- { serverError INDEX_NOT_USED }
-- a query that reads no part has no read step
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM (SELECT count() FROM t6 SETTINGS use_skip_indexes = 0, force_data_skipping_indices = 'ic') SETTINGS use_skip_indexes = 1, optimize_trivial_count_query = 1) WHERE explain LIKE '  status:%' OR explain LIKE '  reason:%';
DROP HYPOTHETICAL INDEX i6 ON t6;
-- the forced index of the table does not fail the plan that weighs a hypothetical projection
CREATE HYPOTHETICAL PROJECTION p6 ON t6 (SELECT * ORDER BY b);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM t6 WHERE b = 42 AND c > 5 SETTINGS force_data_skipping_indices = 'ic') WHERE explain LIKE '  status:%';

DROP TABLE t6;
DROP TABLE t5;
DROP TABLE t4;
DROP TABLE ts;
DROP TABLE t3;
DROP TABLE t2;
