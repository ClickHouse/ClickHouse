-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A range function with a long grid aggregates the samples of a selector by `id` in the order of the samples table,
-- so only a few series are in memory at once instead of all of them. A short grid keeps the aggregation by `group`.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';
-- Defend the plan checks against the randomization of settings in CI.
SET optimize_aggregation_in_order = 1;
SET query_plan_enable_optimizations = 1;
SET query_plan_aggregation_in_order = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- 20 counters in 4 jobs, a sample every 15 seconds for 1 hour: the counter `instance = n` grows by `n + 1` every 15 seconds.
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map('job', toString(number % 4), 'instance', toString(number)),
       arrayMap(j -> (toDateTime64(15 * j, 3), toFloat64(j * (number + 1))), range(241))
FROM numbers(20);

SELECT '-- a range query with a long grid aggregates in order';
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') > 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQueryRange(ts, 'sum by (job) (rate(m[5m]))', 600, 3600, 4));

SELECT '-- so does an instant selector, which is last_over_time over the same samples';
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') > 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQueryRange(ts, 'sum by (job) (m)', 600, 3600, 4));

SELECT '-- a range query with a short grid (51 points) does not';
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') = 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQueryRange(ts, 'sum by (job) (rate(m[5m]))', 600, 3600, 60));

SELECT '-- neither does an instant query, which has a grid of one point';
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') = 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[5m]))', 3600));

SELECT '-- an explicit optimize_aggregation_in_order = 0 is respected';
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') = 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQueryRange(ts, 'sum by (job) (rate(m[5m]))', 600, 3600, 4) SETTINGS optimize_aggregation_in_order = 0);

-- The rate of `instance = n` is (n + 1) / 15 per second, so the job `k` sums to (5 * k + 45) / 15 at every step.
SELECT '-- rate, in order';
SELECT tags, arrayDistinct(arrayMap(x -> round(x.2, 6), samples)), length(samples)
FROM prometheusQueryRange(ts, 'sum by (job) (rate(m[5m]))', 600, 3600, 4) ORDER BY tags;
SELECT '-- rate, not in order';
SELECT tags, arrayDistinct(arrayMap(x -> round(x.2, 6), samples)), length(samples)
FROM prometheusQueryRange(ts, 'sum by (job) (rate(m[5m]))', 600, 3600, 4) ORDER BY tags SETTINGS optimize_aggregation_in_order = 0;

SELECT '-- every series, in order and not in order';
SELECT count(), sum(length(samples)) FROM prometheusQueryRange(ts, 'rate(m[5m])', 600, 3600, 4);
SELECT count(), sum(length(samples)) FROM prometheusQueryRange(ts, 'rate(m[5m])', 600, 3600, 4) SETTINGS optimize_aggregation_in_order = 0;

SELECT '-- instant selector, in order and not in order';
SELECT tags, samples[1], samples[-1] FROM prometheusQueryRange(ts, 'sum by (job) (m)', 600, 3600, 4) ORDER BY tags;
SELECT tags, samples[1], samples[-1] FROM prometheusQueryRange(ts, 'sum by (job) (m)', 600, 3600, 4) ORDER BY tags SETTINGS optimize_aggregation_in_order = 0;

DROP TABLE ts;

SELECT '-- a table of version 9 can change id_generator, so the same tags can have two identifiers: it does not aggregate by id';
DROP TABLE IF EXISTS ts9;
CREATE TABLE ts9 ENGINE = TimeSeries
SETTINGS version = 9, recent_samples_ttl_seconds = 0, id_type = 'UInt64', id_generator = 'sipHash64(tags)';
INSERT INTO ts9 (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(0, 3), 0.), (toDateTime64(15, 3), 1.)]);
ALTER TABLE ts9 MODIFY SETTING id_generator = 'cityHash64(tags)';
INSERT INTO ts9 (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(30, 3), 2.), (toDateTime64(45, 3), 3.)]);
SELECT countSubstrings(arrayStringConcat(groupArray(explain), '\n'), 'AggregatingInOrderTransform') = 0
FROM (EXPLAIN PIPELINE SELECT * FROM prometheusQueryRange(ts9, 'count_over_time(m[1h])', 60, 1500, 2));
SELECT tags, arrayDistinct(arrayMap(x -> x.2, samples)), length(samples) FROM prometheusQueryRange(ts9, 'count_over_time(m[1h])', 60, 1500, 2);
SELECT tags, length(samples) FROM prometheusQueryRange(ts9, 'm', 60, 1500, 2);
DROP TABLE ts9;
