-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: the initiator sends the argument of `timeSeriesSamples` to the replicas unqualified,
-- so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.

-- Regression test for normalization order across unmerged parts of a bucketed TimeSeries table:
-- Prometheus stale markers (`0x7FF0000000000002`) must be filtered out BEFORE duplicate timestamps
-- across unmerged parts are collapsed by `TimeSeriesDuplicateTimestampRule::floatSampleWinner`.
-- Because `compareFloats` orders NaNs by bit pattern, deduplicating first would let the stale marker
-- (`0x7FF0000000000002`) beat an sNaN payload (`0x7FF0000000000001`), then drop it and leave only
-- one sample (emitting NULL / empty instead of NaN).

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 600, recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = AggregatingMergeTree
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

-- Part 1
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('case', 'snan_first'), [(toDateTime64(10, 3), 1.), (toDateTime64(20, 3), reinterpret(0x7FF0000000000001, 'Float64'))]),
    ('m', map('case', 'stale_first'), [(toDateTime64(10, 3), 1.), (toDateTime64(20, 3), reinterpret(0x7FF0000000000002, 'Float64'))]),
    ('m', map('case', 'stale_only'), [(toDateTime64(10, 3), 1.), (toDateTime64(20, 3), reinterpret(0x7FF0000000000002, 'Float64'))]),
    ('m', map('case', 'finite_and_stale'), [(toDateTime64(10, 3), 1.), (toDateTime64(20, 3), reinterpret(0x7FF0000000000002, 'Float64'))]);

-- Part 2 (kept unmerged from Part 1 by merge pool settings above)
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('case', 'snan_first'), [(toDateTime64(20, 3), reinterpret(0x7FF0000000000002, 'Float64'))]),
    ('m', map('case', 'stale_first'), [(toDateTime64(20, 3), reinterpret(0x7FF0000000000001, 'Float64'))]),
    ('m', map('case', 'stale_only'), [(toDateTime64(20, 3), reinterpret(0x7FF0000000000002, 'Float64'))]),
    ('m', map('case', 'finite_and_stale'), [(toDateTime64(20, 3), 5.)]);

SELECT '-- verify two unmerged rows exist per series in samples table';
SELECT t.tags['case'] AS c, count() AS unmerged_rows
FROM timeSeriesSamples(ts) AS s
JOIN timeSeriesTags(ts) AS t ON s.id = t.id
GROUP BY c
ORDER BY c;

SELECT '-- rate over unmerged parts preserves 0x7FF0000000000001 as NaN in both part orders';
SELECT
    tags['case'] AS c,
    length(samples) AS points,
    isNaN(samples[1].2) AS is_nan,
    if(isNaN(samples[1].2), 0, round(samples[1].2, 6)) AS finite_val
FROM prometheusQueryRange(ts, 'rate(m[20s])', 20, 20, 10)
ORDER BY c;

SELECT '-- increase over unmerged parts';
SELECT
    tags['case'] AS c,
    length(samples) AS points,
    isNaN(samples[1].2) AS is_nan,
    if(isNaN(samples[1].2), 0, round(samples[1].2, 6)) AS finite_val
FROM prometheusQueryRange(ts, 'increase(m[20s])', 20, 20, 10)
ORDER BY c;

SELECT '-- delta over unmerged parts';
SELECT
    tags['case'] AS c,
    length(samples) AS points,
    isNaN(samples[1].2) AS is_nan,
    if(isNaN(samples[1].2), 0, round(samples[1].2, 6)) AS finite_val
FROM prometheusQueryRange(ts, 'delta(m[20s])', 20, 20, 10)
ORDER BY c;

DROP TABLE ts;
