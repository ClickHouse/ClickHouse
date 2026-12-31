-- Tags: no-parallel-replicas
-- no-parallel-replicas: the test checks the shape of the local query plan.

-- Lazy FINAL must not ignore SAMPLE: the result and `_sample_factor` must match regular FINAL.

DROP TABLE IF EXISTS t_lazy_final_sample;

CREATE TABLE t_lazy_final_sample (CounterID UInt32, UserID UInt64, version UInt64, s String)
ENGINE = ReplacingMergeTree(version)
ORDER BY (CounterID, intHash32(UserID))
SAMPLE BY intHash32(UserID);

SYSTEM STOP MERGES t_lazy_final_sample;

-- Two overlapping parts.
INSERT INTO t_lazy_final_sample SELECT number % 10, number, 1, toString(number % 10) FROM numbers(1000);
INSERT INTO t_lazy_final_sample SELECT number % 10, number, 2, toString(number % 10) FROM numbers(1000) WHERE number % 2 = 0;

SET query_plan_optimize_lazy_final = 1, min_filtered_ratio_for_lazy_final = 0;

SELECT 'sample', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 WHERE s = '7';
SELECT 'sample offset', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 OFFSET 1 / 2 WHERE s = '7';
SELECT 'prewhere', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 PREWHERE s = '7';

-- `SAMPLE 1` and an absolute size covering all rows read without sampling, so lazy FINAL still applies.
SELECT 'sample 1', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 WHERE s = '7';
SELECT 'sample 1000000', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1000000 WHERE s = '7';

SELECT 'plan no sample', countIf(explain LIKE '%InputSelector%') > 0 FROM (EXPLAIN SELECT count() FROM t_lazy_final_sample FINAL WHERE s = '7');
SELECT 'plan sample 1', countIf(explain LIKE '%InputSelector%') > 0 FROM (EXPLAIN SELECT count() FROM t_lazy_final_sample FINAL SAMPLE 1 WHERE s = '7');
SELECT 'plan sample 1000000', countIf(explain LIKE '%InputSelector%') > 0 FROM (EXPLAIN SELECT count() FROM t_lazy_final_sample FINAL SAMPLE 1000000 WHERE s = '7');
SELECT 'plan sample 1/2', countIf(explain LIKE '%InputSelector%') > 0 FROM (EXPLAIN SELECT count() FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 WHERE s = '7');

-- A part that does not overlap the others: the parts are split into non-intersecting and intersecting.
INSERT INTO t_lazy_final_sample SELECT 100 + number % 10, number, 1, toString(number % 10) FROM numbers(1000);

SELECT 'partial split', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 WHERE s = '7';

-- All parts are non-intersecting: the result must still match regular FINAL with SAMPLE.
SYSTEM START MERGES t_lazy_final_sample;
OPTIMIZE TABLE t_lazy_final_sample FINAL;

SELECT 'non-intersecting', count(), sum(_sample_factor) FROM t_lazy_final_sample FINAL SAMPLE 1 / 2 WHERE s = '7';

DROP TABLE t_lazy_final_sample;

-- An absolute sample size on a merged part must be normalized against all rows, not the already sampled ranges.
DROP TABLE IF EXISTS t_lazy_final_absolute_sample;
CREATE TABLE t_lazy_final_absolute_sample (id UInt64, s String)
ENGINE = ReplacingMergeTree
ORDER BY intHash32(id) SAMPLE BY intHash32(id)
SETTINGS index_granularity = 16;
INSERT INTO t_lazy_final_absolute_sample SELECT number, 'x' FROM numbers(1000);
OPTIMIZE TABLE t_lazy_final_absolute_sample FINAL;

SELECT 'absolute', count() = (SELECT count() FROM t_lazy_final_absolute_sample FINAL SAMPLE 100 WHERE s = 'x' SETTINGS query_plan_optimize_lazy_final = 0),
    any(_sample_factor) FROM t_lazy_final_absolute_sample FINAL SAMPLE 100 WHERE s = 'x';

DROP TABLE t_lazy_final_absolute_sample;

-- Fractional bounds that round to the whole key domain clear the sampling filter but keep `_sample_factor`.
DROP TABLE IF EXISTS t_lazy_final_rounded_sample;
CREATE TABLE t_lazy_final_rounded_sample (id UInt8, version UInt64, s String)
ENGINE = ReplacingMergeTree(version)
ORDER BY id SAMPLE BY id;
SYSTEM STOP MERGES t_lazy_final_rounded_sample;
INSERT INTO t_lazy_final_rounded_sample SELECT number, 1, toString(number % 10) FROM numbers(256);
INSERT INTO t_lazy_final_rounded_sample SELECT number, 2, toString(number % 10) FROM numbers(256) WHERE number % 2 = 0;

SELECT 'rounded', count(), any(_sample_factor) FROM t_lazy_final_rounded_sample FINAL SAMPLE 0.999 OFFSET 0.001 WHERE s = '7';

DROP TABLE t_lazy_final_rounded_sample;
