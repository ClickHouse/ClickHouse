-- The levels of `samples_downsampling_periods` become TTL GROUP BY rules of the inner samples table: a row whose samples are all
-- older than the offset keeps the last float and histogram sample of each interval (k * interval, (k + 1) * interval].
-- A row holds the samples of (bucket - step, bucket], so each interval lies in one row. OPTIMIZE reduces every row that has expired.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';
-- The test prints the definitions of the inner tables.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_copy;

SELECT '-- the generated TTL and setting of the inner samples table';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '120:20,3600:60';
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%' FORMAT TSVRaw;

SELECT '-- a copy of the table generates the same TTL from the stored definition';
CREATE TABLE ts_copy AS ts;
SELECT count(), uniqExact(engine_full) FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%' AND engine_full LIKE '% TTL %GROUP BY id, bucket%';
DROP TABLE ts_copy;

SELECT '-- a copy pinned to a version without the downsampling setting does not inherit it';
CREATE TABLE ts_copy AS ts SETTINGS version = 15;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%' AND engine_full LIKE '%GROUP BY%';
SELECT create_table_query LIKE '%samples_downsampling_periods%', create_table_query LIKE '%ttl_group_by_only_fully_expired_parts%' FROM system.tables WHERE database = currentDatabase() AND name = 'ts_copy';
DROP TABLE ts_copy;

SELECT '-- the rows past both levels keep the last sample of each 60 second interval';

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map(), [(toDateTime64(0, 3), 1.), (toDateTime64(10, 3), 2.), (toDateTime64(19, 3), 3.), (toDateTime64(20, 3), 4.), (toDateTime64(45, 3), 5.), (toDateTime64(59, 3), 6.)]),
    ('m', map(), [(toDateTime64(60, 3), 7.), (toDateTime64(90, 3), 8.)]),
    ('m', map(), [(toDateTime64(130, 3), 9.), (toDateTime64(131, 3), 10.)]);

OPTIMIZE TABLE ts FINAL;
SELECT bucket, samples, min_time, max_time FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY bucket;

SELECT '-- a late sample in a reduced interval is reduced by the next merge';
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(100, 3), 0.)]);
OPTIMIZE TABLE ts FINAL;
SELECT bucket, samples FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY bucket;
DROP TABLE ts;

SELECT '-- the rows past the first level only keep the last sample of each 20 second interval';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '120:20,36500d:60';
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map(), arrayMap(i -> (toDateTime64('2000-01-15 00:00:00', 3) + toIntervalSecond(i), toFloat64(i)), [1, 10, 19, 20, 45, 59, 60]);
OPTIMIZE TABLE ts FINAL;
SELECT arrayMap(x -> (toUnixTimestamp(x.timestamp) - toUnixTimestamp(bucket) + 60, x.value), samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
DROP TABLE ts;

SELECT '-- a row expires at the end of its bucket + the offset: a row which is not old enough is kept as is';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1d:20s';
-- A bucket of 2000 and a bucket in an hour.
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map(), arrayMap(i -> (toDateTime64(t, 3) + toIntervalSecond(i), toFloat64(i)), range(1, 61))
FROM (SELECT arrayJoin([toDateTime('2000-01-01 00:00:00'), toStartOfMinute(now() + toIntervalHour(1))]) AS t);
SELECT group_by_ttl_info.max FROM system.parts WHERE database = currentDatabase() AND table LIKE '.inner\_id.samples.%' AND active AND partition = '200001';
OPTIMIZE TABLE ts FINAL;
SELECT toYYYYMM(bucket) = 200001 ? toString(bucket) : 'in an hour', length(samples)
FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY bucket;
DROP TABLE ts;

SELECT '-- the intervals count from the Unix epoch for the timestamps of type UInt32 too';

CREATE TABLE ts (samples Array(Tuple(UInt32, Float64))) ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 70, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1s:7s';
INSERT INTO ts (metric_name, tags, samples) SELECT 'm', map(), arrayMap(i -> (toUInt32(i), toFloat64(i)), range(1, 71));
OPTIMIZE TABLE ts FINAL;
SELECT arrayMap(x -> toUnixTimestamp(x.timestamp), samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
DROP TABLE ts;

SELECT '-- a bucket after 2106 is not expired';

CREATE TABLE ts (samples Array(Tuple(DateTime64(3, 'UTC'), Float64))) ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '30d:20s';
INSERT INTO ts (metric_name, tags, samples) SELECT 'm', map(), arrayMap(i -> (toDateTime64('2110-01-01 00:00:00', 3, 'UTC') + toIntervalSecond(i), toFloat64(i)), range(1, 61));
OPTIMIZE TABLE ts FINAL;
SELECT bucket, length(samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
DROP TABLE ts;

SELECT '-- the histogram samples are reduced the same way, the float samples of the same row independently';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1s:20s';
-- The histogram samples as (seconds, count) and the hints they are stored with:
--     the bucket ending at 120 seconds: (101, 90) unknown, (119, 100) not_reset
--     the bucket ending at 180 seconds: (121, 5) unknown, (139, 7) not_reset, (141, 3) reset, (159, 4) not_reset
-- After the reduction the samples at 119 and 139 seconds are the first kept samples of their rows: their predecessors are
-- removed, so they get the hint `unknown`. The sample at 159 seconds follows the one at 139 seconds, so it gets the hint of the reset.
INSERT INTO ts (metric_name, histograms)
SELECT 'm', CAST([(toDateTime64(101, 3), 90, 90, 90), (toDateTime64(119, 3), 100, 100, 100),
                  (toDateTime64(121, 3), 5, 5, 5), (toDateTime64(139, 3), 7, 7, 7), (toDateTime64(141, 3), 3, 3, 3), (toDateTime64(159, 3), 4, 4, 4)],
                 'Array(Tuple(timestamp DateTime64(3), count_int Int64, zero_count_int Int64, sum Float64))');
INSERT INTO ts (metric_name, samples) SELECT 'm', [(toDateTime64(110, 3), 1.), (toDateTime64(115, 3), 2.)];
OPTIMIZE TABLE ts FINAL;
SELECT arrayMap(s -> (toUnixTimestamp(s.timestamp), s.count_int, s.counter_reset_hint), histograms), arrayMap(s -> (toUnixTimestamp(s.timestamp), s.value), samples)
FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY bucket;
DROP TABLE ts;

SELECT '-- the generated rules are added to the declared TTL and settings, which are kept by a copy';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1s:20s'
SAMPLES INNER ENGINE = AggregatingMergeTree TTL toDateTime(bucket, 'UTC') + toIntervalDay(400) SETTINGS ttl_only_drop_parts = 1;
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%' FORMAT TSVRaw;
-- A copy with other levels gets the rules of its own levels.
CREATE TABLE ts_copy AS ts SETTINGS samples_downsampling_periods = '1s:30s';
SELECT count(), uniqExact(engine_full),
       countIf(engine_full LIKE '% TTL toDateTime(bucket, \'UTC\') + toIntervalDay(400), toDateTime64(bucket, 0, \'UTC\') + %'),
       countIf(countSubstrings(engine_full, 'GROUP BY') = 1), countIf(engine_full LIKE '%, 30)%'),
       countIf(engine_full LIKE '%ttl\_only\_drop\_parts = 1%' AND engine_full LIKE '%ttl\_group\_by\_only\_fully\_expired\_parts = 1%')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%';
DROP TABLE ts_copy;
-- A copy without the setting keeps the declared rule and setting only.
CREATE TABLE ts_copy AS ts SETTINGS samples_downsampling_periods = '';
SELECT countIf(engine_full LIKE '% TTL toDateTime(bucket, \'UTC\') + toIntervalDay(400) SETTINGS %' AND engine_full LIKE '%ttl\_only\_drop\_parts = 1%'
               AND engine_full NOT LIKE '%ttl\_group\_by\_only\_fully\_expired\_parts%')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%';
DROP TABLE ts_copy;
DROP TABLE ts;

SELECT '-- a definition which holds the generated rules already, as on another replica, keeps one copy of them';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1s:20s'
SAMPLES INNER ENGINE = AggregatingMergeTree
TTL toDateTime64(bucket, 0, 'UTC') + toIntervalSecond(1) GROUP BY id, bucket
    SET samples = timeSeriesDownsampleSortedArray(timeSeriesGroupArray(samples), 20),
        histograms = timeSeriesDownsampleSortedArray(timeSeriesGroupArray(histograms), 20),
        min_time = min(min_time), max_time = max(max_time)
SETTINGS ttl_group_by_only_fully_expired_parts = 1;
SELECT countSubstrings(engine_full, 'GROUP BY'), countSubstrings(engine_full, 'ttl_group_by_only_fully_expired_parts')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%';
DROP TABLE ts;

SELECT '-- a declared primary key (bucket, id) gets the rules grouped in its order, a copy keeps one copy of them';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0, samples_downsampling_periods = '1s:20s'
SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY (bucket, id);
INSERT INTO ts (metric_name, tags, samples) SELECT 'm', map(), arrayMap(i -> (toDateTime64(i, 3), toFloat64(i)), range(1, 61));
OPTIMIZE TABLE ts FINAL;
SELECT arrayMap(x -> toUnixTimestamp(x.timestamp), samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
CREATE TABLE ts_copy AS ts;
SELECT count(), countIf((countSubstrings(engine_full, 'GROUP BY bucket, id') = 1) AND (countSubstrings(engine_full, 'GROUP BY') = 1))
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%';
DROP TABLE ts_copy;
DROP TABLE ts;

SELECT '-- the recent samples table is not reduced, the setting cannot be altered';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, samples_downsampling_periods = '30d:5m';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.recentsamples.%' AND engine_full LIKE '%GROUP BY%';
ALTER TABLE ts MODIFY SETTING samples_downsampling_periods = '60d:5m'; -- { serverError NOT_IMPLEMENTED }
DROP TABLE ts;

SELECT '-- invalid values';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 15, samples_downsampling_periods = '30d:5m'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:0s'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:1500ms'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:7m'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:2h'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:5m,'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:5m,20d:1h'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:5m,60d:12m'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '4d:5m'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:5m'
SAMPLES INNER ENGINE = AggregatingMergeTree TTL toDateTime(bucket) + toIntervalDay(365) GROUP BY id, bucket SET min_time = min(min_time); -- { serverError INCORRECT_QUERY }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_downsampling_periods = '30d:5m'
SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

-- Even without downsampling, merging different buckets or series would hide samples.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 13, recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE ts ENGINE = TimeSeries
SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY bucket; -- { serverError INCORRECT_QUERY }
CREATE TABLE ts ENGINE = TimeSeries
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries
SAMPLES INNER ENGINE = AggregatingMergeTree ORDER BY (bucket, id);
DROP TABLE ts;
