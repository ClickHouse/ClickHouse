-- Random settings limits: optimize_use_projections=(1, None); optimize_aggregation_in_order=(0, 0)

-- A read of an aggregate projection computes the GROUP BY keys after the filters of the query, and applies the filters
-- one after another, as the read of the table does. So an expression that cannot be computed for the rows that a
-- filter removes does not throw.
-- https://github.com/ClickHouse/ClickHouse/issues/140130

DROP TABLE IF EXISTS f;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS g;
DROP ROW POLICY IF EXISTS rp ON r;
DROP TABLE IF EXISTS r;

CREATE TABLE f (k UInt64, v UInt64, PROJECTION p (SELECT k, sum(v) GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO f SELECT number % 2, 1 FROM numbers(20000);

CREATE TABLE t (s String, PROJECTION p (SELECT s, count() GROUP BY s)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES ('0'), ('bad');

CREATE TABLE g (flag UInt8, k UInt64, v UInt64, PROJECTION p (SELECT flag, k, sum(v) GROUP BY flag, k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO g SELECT number % 2, number % 2, 1 FROM numbers(20000);

CREATE TABLE r (s String, PROJECTION p (SELECT s, count() GROUP BY s)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO r VALUES ('0'), ('bad');
CREATE ROW POLICY rp ON r FOR SELECT USING s = '0' TO ALL;

-- { echo }

-- A GROUP BY key, after WHERE, additional_table_filters or a row policy.
SELECT intDiv(10, k) AS g, sum(v) FROM f WHERE k != 0 GROUP BY g;
SELECT intDiv(10, k) AS g, sum(v) FROM f WHERE k != 0 GROUP BY g SETTINGS optimize_use_projections = 0;
SELECT count() FROM t WHERE s = '0' GROUP BY toUInt64(s);
SELECT intDiv(10, k) AS g, sum(v) FROM f WHERE k = 1 GROUP BY g;
SELECT k != 0 AS nz, intDiv(10, k) AS g, sum(v) FROM f WHERE nz GROUP BY nz, g;
SELECT timeSeriesThrowDuplicateSeriesIf(k = 0, toUInt64(0)) AS g, sum(v) FROM f WHERE k != 0 GROUP BY g;
SELECT count() FROM t GROUP BY toUInt64(s) SETTINGS additional_table_filters = {'t': 's = \'0\''};
SELECT count() FROM r GROUP BY toUInt64(s);
SELECT DISTINCT toUInt64(s) FROM t WHERE s = '0';

-- A filter after PREWHERE.
SELECT sum(v) FROM f PREWHERE k != 0 WHERE intDiv(10, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;
SELECT sum(v) FROM g PREWHERE flag WHERE intDiv(10, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;

-- One filter is computed as one expression, with the projection as without it.
SELECT sum(v) FROM f PREWHERE k >= 0 WHERE k != 0 AND intDiv(1, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0; -- { serverError ILLEGAL_DIVISION }
SELECT sum(v) FROM f PREWHERE k >= 0 WHERE k != 0 AND intDiv(1, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0, optimize_use_projections = 0; -- { serverError ILLEGAL_DIVISION }

-- The projection is used.
SELECT count() > 0 FROM (EXPLAIN SELECT intDiv(10, k) AS g, sum(v) FROM f WHERE k != 0 GROUP BY g SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT timeSeriesThrowDuplicateSeriesIf(k = 0, toUInt64(0)) AS g, sum(v) FROM f WHERE k != 0 GROUP BY g SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t GROUP BY toUInt64(s) SETTINGS additional_table_filters = {'t': 's = \'0\''}, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM r GROUP BY toUInt64(s) SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT DISTINCT toUInt64(s) FROM t WHERE s = '0' SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(v) FROM f PREWHERE k != 0 WHERE intDiv(10, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(v) FROM g PREWHERE flag WHERE intDiv(10, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(v) FROM f PREWHERE k >= 0 WHERE k != 0 AND intDiv(1, k) > 0 SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFromMergeTree (p)%';

-- { echoOff }

DROP ROW POLICY rp ON r;
DROP TABLE f;
DROP TABLE t;
DROP TABLE g;
DROP TABLE r;
