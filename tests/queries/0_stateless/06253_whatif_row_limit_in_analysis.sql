-- Tags: no-parallel-replicas, no-replicated-database
-- a row limit bounds what EXPLAIN WHATIF reads for its estimates and does not fail the analysis of the query
-- the twin table with the real projection shows the read of the optimizer

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS twin;

CREATE TABLE t (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t SELECT number, number % 1000, number FROM numbers(100000);
CREATE TABLE twin (a UInt64, b UInt64, v UInt64, PROJECTION p_b (SELECT a, b, v ORDER BY b)) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO twin SELECT number, number % 1000, number FROM numbers(100000);

CREATE HYPOTHETICAL PROJECTION p_b ON t (SELECT a, b, v ORDER BY b);

SELECT '-- the hypothetical projection: an estimate from a sample';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF projection_scan_budget_rows = 1000 SELECT a, v FROM t WHERE b = 42 SETTINGS max_rows_to_read = 20000)
WHERE match(explain, '^ +(status|verdict|empirical_status|empirical_reason):');
SELECT a, v FROM twin WHERE b = 42 FORMAT Null SETTINGS max_rows_to_read = 20000, log_comment = '06253_twin';
SELECT count(), sum(v) FROM (SELECT a, v FROM twin WHERE b = 42) SETTINGS max_rows_to_read = 20000;
SYSTEM FLUSH LOGS query_log;

SELECT '-- the sample and the span against the read of the twin';
WITH (SELECT groupArray(trim(explain)) FROM (EXPLAIN WHATIF projection_scan_budget_rows = 1000 SELECT a, v FROM t WHERE b = 42
                                             SETTINGS max_rows_to_read = 20000)) AS lines,
     arrayFirst(l -> startsWith(l, 'marks_span:'), lines) AS span,
     arrayFirst(l -> startsWith(l, 'sampled_marks:'), lines) AS sampled
SELECT toUInt64(extract(sampled, 'sampled_marks: +(\\d+) /')) < toUInt64(extract(sampled, '/ (\\d+)')) AS from_a_sample,
       toUInt64(extract(span, 'marks_span: +(\\d+) to')) <= marks AND marks <= toUInt64(extract(span, ' to (\\d+)')) AS span_contains_twin,
       arrayMap(x -> splitByChar('.', x)[-1], projections) AS twin_projections
FROM (SELECT ProfileEvents['SelectedMarks'] AS marks, projections FROM system.query_log
      WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06253_twin'
      ORDER BY event_time_microseconds DESC LIMIT 1);

SELECT '-- only a hypothetical index';
DROP HYPOTHETICAL PROJECTION p_b ON t;
CREATE HYPOTHETICAL INDEX i_b ON t (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, v FROM t WHERE b = 42 SETTINGS max_rows_to_read = 20000)
WHERE match(explain, '^ +(status|empirical_status|empirical_reason):');
WITH (SELECT groupArray(trim(explain)) FROM (EXPLAIN WHATIF SELECT a, v FROM t WHERE b = 42 SETTINGS max_rows_to_read = 20000)) AS lines,
     arrayFirst(l -> startsWith(l, 'sampled_marks:'), lines) AS sampled
SELECT toUInt64(extract(sampled, 'sampled_marks: +(\\d+) /')) < toUInt64(extract(sampled, '/ (\\d+)')) AS from_a_sample;

SELECT '-- the query itself still throws';
SELECT a, v FROM t WHERE b = 42 FORMAT Null SETTINGS max_rows_to_read = 20000; -- { serverError TOO_MANY_ROWS }

SELECT '-- through a view with SQL SECURITY DEFINER';
DROP VIEW IF EXISTS v_definer;
CREATE VIEW v_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT a, b, v FROM t;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, v FROM v_definer WHERE b = 42 SETTINGS max_rows_to_read = 20000)
WHERE match(explain, '^ +(status|empirical_status):');
SELECT a, v FROM v_definer WHERE b = 42 FORMAT Null SETTINGS max_rows_to_read = 20000; -- { serverError TOO_MANY_ROWS }
DROP VIEW v_definer;

SELECT '-- the validation of a hypothetical projection does not apply a forced projection to its scalar subqueries';
DROP TABLE IF EXISTS lookup;
CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lookup SELECT number FROM numbers(1000);
DROP HYPOTHETICAL INDEX i_b ON t;
CREATE HYPOTHETICAL PROJECTION p_c ON t (SELECT a, b + (SELECT sum(x) FROM lookup WHERE x % 3 = 1) AS c ORDER BY c);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t WHERE a = 42 SETTINGS force_optimize_projection = 1)
WHERE match(explain, '^ +(status|verdict):');
DROP HYPOTHETICAL PROJECTION p_c ON t;
DROP TABLE lookup;

DROP TABLE t;
DROP TABLE twin;
