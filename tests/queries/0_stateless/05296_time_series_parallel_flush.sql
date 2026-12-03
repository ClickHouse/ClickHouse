-- Tags: no-async-insert, no-random-settings
-- A TimeSeries insert finishes the tags table, then writes the samples and recent samples tables.
-- A failed samples write leaves recent samples and dependent views empty.
-- Strict insert block limits still split a block that covers too many partitions.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP VIEW IF EXISTS ext_samples_mv, ts_outer_mv, fail_mv, view_recent_mv SYNC;
DROP TABLE IF EXISTS ts, ts_ext, ts_ext_tags, ts_ext_samples, ts_ext_recent, ts_after, ts_outer, ts_outer_dest, ext_samples_dest, ts_fail, fail_mv_dest, ts_part, ts_def, ts_view_barrier, view_dest, ts_mem, ts_mem_tags, ts_mem_samples, ts_mem_recent, ts_strict, ts_strict_recent, ts_parts, ts_total SYNC;

SELECT '--- an insert writes the same rows to the tags, samples and recent samples tables ---';
-- TTL 10 days. The samples stay inside the current hour, so the background TTL cannot drop them during the test.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000;
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.), (toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 2 MINUTE, 2.)]),
    ('m', map('env', 'dev'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 3 MINUTE, 3.)]);
SELECT metric_name, tags['env'] AS env FROM timeSeriesTags(ts) ORDER BY env;
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM timeSeriesSamples(ts) ORDER BY value;
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
DROP TABLE ts SYNC;

SELECT '--- inner target tables get the same rows ---';
CREATE TABLE ts_ext_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String), CONSTRAINT c CHECK if(metric_name = 'bad_tags', sleepEachRow(0.2) != 0, 1)) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE ts_ext_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_ext_recent (id UUID, timestamp DateTime64(3), value Float64, CONSTRAINT c CHECK value != 2000) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_ext ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000 SAMPLES ts_ext_samples RECENT SAMPLES ts_ext_recent TAGS ts_ext_tags;
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT metric_name, tags['env'] AS env FROM ts_ext_tags ORDER BY env;
SELECT value FROM ts_ext_samples ORDER BY value;
SELECT value FROM ts_ext_recent ORDER BY value;

SELECT '--- a failed tags write rejects the bad metric name ---';
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('bad_tags', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 10.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_tags';
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.timeranges\\.');
SELECT count() FROM ts_ext_samples WHERE value = 10;
SELECT count() FROM ts_ext_recent WHERE value = 10;

SELECT '--- a failed recent samples write rejects the bad value after the tags are committed ---';
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('bad_recent', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 2000.)]); -- { serverError VIOLATED_CONSTRAINT }
-- The samples table is written in parallel with the recent samples table, so its content is not checked here.
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_recent';
SELECT count() FROM ts_ext_recent WHERE value = 2000;

SELECT '--- an insert after a failure still writes all three tables ---';
CREATE TABLE ts_after ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000;
INSERT INTO ts_after (metric_name, tags, samples) VALUES ('m', map('env', 'dev'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 5.)]);
SELECT metric_name, tags['env'] AS env, count() FROM timeSeriesTags(ts_after) GROUP BY metric_name, env ORDER BY env;
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM timeSeriesSamples(ts_after) ORDER BY value;
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
DROP TABLE ts_after SYNC;

SELECT '--- early block commit still rejects a bad metric name ---';
CREATE TABLE ext_samples_dest (timestamp DateTime64(3)) ENGINE = MergeTree ORDER BY timestamp;
CREATE MATERIALIZED VIEW ext_samples_mv TO ext_samples_dest AS SELECT timestamp FROM ts_ext_samples;
INSERT INTO ts_ext (metric_name, tags, samples) SETTINGS input_format_connection_handling = 1, input_format_max_block_wait_ms = 1 VALUES ('bad_tags', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 11.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_tags';
SELECT count() FROM ts_ext_samples WHERE value = 11;
SELECT count() FROM ts_ext_recent WHERE value = 11;
SELECT count() FROM ext_samples_dest;
INSERT INTO ts_ext (metric_name, tags, samples) SETTINGS wait_for_part_commit_in_dependent_materialized_views = 1 VALUES ('bad_tags', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 12.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_tags';
SELECT count() FROM ts_ext_samples WHERE value = 12;
SELECT count() FROM ts_ext_recent WHERE value = 12;
SELECT count() FROM ext_samples_dest;

SELECT '--- a materialized view on the time series table receives the inserted rows ---';
CREATE TABLE ts_outer ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000;
CREATE TABLE ts_outer_dest (metric_name String) ENGINE = MergeTree ORDER BY metric_name;
CREATE MATERIALIZED VIEW ts_outer_mv TO ts_outer_dest AS SELECT metric_name FROM ts_outer;
INSERT INTO ts_outer (metric_name, tags, samples) VALUES ('mv', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 7.)]);
SELECT metric_name FROM ts_outer_dest;
DROP VIEW ext_samples_mv, ts_outer_mv SYNC;
DROP TABLE ts_ext, ts_ext_tags, ts_ext_samples, ts_ext_recent, ext_samples_dest, ts_outer, ts_outer_dest SYNC;

SELECT '--- a failed samples write leaves no recent rows and no view rows ---';
CREATE TABLE ts_fail ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000
SAMPLES INNER COLUMNS (guard SimpleAggregateFunction(max, UInt8) MATERIALIZED throwIf(arrayExists(x -> x.2 >= 40, samples), 'bad'));
CREATE TABLE fail_mv_dest (metric_name String) ENGINE = MergeTree ORDER BY metric_name;
CREATE MATERIALIZED VIEW fail_mv TO fail_mv_dest AS SELECT metric_name FROM ts_fail;
INSERT INTO ts_fail (metric_name, tags, samples) VALUES ('ok', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
INSERT INTO ts_fail (metric_name, tags, samples) VALUES ('bad', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 42.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.tags\\.') WHERE metric_name = 'bad';
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad';
SELECT metric_name FROM fail_mv_dest ORDER BY metric_name;

SELECT '--- max_threads = 1 ---';
INSERT INTO ts_fail (metric_name, tags, samples) SETTINGS max_threads = 1 VALUES ('bad_sync', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 41.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad_sync';

SELECT '--- a later block failure leaves no recent rows for that block ---';
INSERT INTO ts_fail (metric_name, tags, samples)
SELECT if(number = 0, 'good_block', 'bad_block'), map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, if(number = 0, toFloat64(1), toFloat64(42)))]
FROM numbers(2)
SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0, max_insert_block_size = 1; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') ORDER BY value;
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') ORDER BY value;
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad_block';
DROP VIEW fail_mv SYNC;
DROP TABLE ts_fail, fail_mv_dest SYNC;

SELECT '--- a partitioned recent target keeps no rows when samples fail ---';
CREATE TABLE ts_part ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 864000, recent_samples_partition_by = 'toDate(bucket)'
SAMPLES INNER COLUMNS (guard SimpleAggregateFunction(max, UInt8) MATERIALIZED throwIf((sleepEachRow(1) + arrayExists(x -> x.2 >= 40, samples)) != 0, 'bad'));
INSERT INTO ts_part (metric_name, tags, samples) SETTINGS max_insert_delayed_streams_for_parallel_write = 0
VALUES ('m', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 42.), (toDateTime64('2020-01-02 00:00:00', 3), 43.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') WHERE arrayExists(x -> x.2 = 42, samples);

SELECT '--- max_insert_delayed_streams_for_parallel_write = 6 ---';
INSERT INTO ts_part (metric_name, tags, samples) SETTINGS max_insert_delayed_streams_for_parallel_write = 6
VALUES ('m6', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 42.), (toDateTime64('2020-01-02 00:00:00', 3), 43.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') WHERE arrayExists(x -> x.2 = 42, samples);
DROP TABLE ts_part SYNC;

SELECT '--- a recent target stores a default column ---';
CREATE TABLE ts_def ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000
RECENT SAMPLES INNER COLUMNS (extra UInt8 DEFAULT 7)
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS allow_dimensions_outside_sorting_key = 1;
INSERT INTO ts_def (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT extra FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
DROP TABLE ts_def SYNC;

SELECT '--- rejected sample ---';
CREATE TABLE ts_ext_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE ts_ext_samples (id UUID, timestamp DateTime64(3), value Float64, CONSTRAINT c CHECK sleepEachRow(2) = 0 AND value < 40) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_ext_recent (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_view_barrier ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000 SAMPLES ts_ext_samples RECENT SAMPLES ts_ext_recent TAGS ts_ext_tags;
CREATE TABLE view_dest (timestamp DateTime64(3)) ENGINE = MergeTree ORDER BY timestamp;
CREATE MATERIALIZED VIEW view_recent_mv TO view_dest AS SELECT timestamp FROM ts_ext_recent;
INSERT INTO ts_view_barrier (metric_name, tags, samples) SETTINGS max_threads = 4, parallel_view_processing = 1, max_block_size = 1 VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 42.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_samples;
SELECT count() FROM ts_ext_recent;
SELECT count() FROM view_dest;

SELECT '--- accepted sample ---';
INSERT INTO ts_view_barrier (metric_name, tags, samples) SETTINGS max_threads = 4, parallel_view_processing = 1, max_block_size = 1 VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT count() FROM ts_ext_samples;
SELECT count() FROM ts_ext_recent;
SELECT count() FROM view_dest;
DROP VIEW view_recent_mv SYNC;
DROP TABLE ts_view_barrier, ts_ext_tags, ts_ext_samples, ts_ext_recent, view_dest SYNC;

SELECT '--- an external Memory tags target rejects a bad metric name ---';
CREATE TABLE ts_mem_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String), CONSTRAINT c CHECK metric_name != 'bad') ENGINE = Memory;
CREATE TABLE ts_mem_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_mem_recent (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_mem ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000 SAMPLES ts_mem_samples RECENT SAMPLES ts_mem_recent TAGS ts_mem_tags;
INSERT INTO ts_mem (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT count() FROM ts_mem_tags;
SELECT count() FROM ts_mem_samples;
SELECT count() FROM ts_mem_recent;
INSERT INTO ts_mem (metric_name, tags, samples) VALUES ('bad', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 2.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_mem_tags WHERE metric_name = 'bad';
SELECT count() FROM ts_mem_samples WHERE value = 2;
SELECT count() FROM ts_mem_recent WHERE value = 2;
DROP TABLE ts_mem, ts_mem_tags, ts_mem_samples, ts_mem_recent SYNC;

-- Strict insert block limits are disabled for async inserts, so this section runs with synchronous inserts.
-- The samples table is partitioned by day, so a block with four days violates max_partitions_per_insert_block = 2
-- unless the inner insert splits it at max_insert_block_size = 2.
SET use_strict_insert_block_limits = 1, max_insert_block_size = 2, min_insert_block_size_rows = 2, min_insert_block_size_bytes = 0, max_partitions_per_insert_block = 2;

SELECT '--- four days in one series are written as blocks of two rows ---';
CREATE TABLE ts_strict ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_partition_by = 'toDate(bucket)';
INSERT INTO ts_strict (metric_name, tags, samples) VALUES
    ('m', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
DROP TABLE ts_strict SYNC;

SELECT '--- the same insert with one thread ---';
CREATE TABLE ts_strict ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_partition_by = 'toDate(bucket)';
INSERT INTO ts_strict (metric_name, tags, samples) SETTINGS max_threads = 1 VALUES
    ('m', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
DROP TABLE ts_strict SYNC;

SELECT '--- the same insert with a recent samples table ---';
CREATE TABLE ts_strict_recent ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, samples_partition_by = 'toDate(bucket)', recent_samples_partition_by = 'toDate(bucket)';
INSERT INTO ts_strict_recent (metric_name, tags, samples) VALUES
    ('m', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
SELECT count() FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.');
DROP TABLE ts_strict_recent SYNC;

SET use_strict_insert_block_limits = 0;

SELECT '--- part-count admission is checked once per insert ---';
CREATE TABLE ts_parts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS parts_to_delay_insert = 0, parts_to_throw_insert = 2, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO ts_parts (metric_name, tags, samples)
SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0
SELECT 'm', map('k', toString(number)), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(samples[1].2)) FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
INSERT INTO ts_parts (metric_name, tags, samples) VALUES ('m', map('k', '3'), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }
DROP TABLE ts_parts SYNC;

CREATE TABLE ts_total ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_parts_in_total = 2, parts_to_delay_insert = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO ts_total (metric_name, tags, samples)
SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0
SELECT 'm', map('k', toString(number)), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(samples[1].2)) FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.');
INSERT INTO ts_total (metric_name, tags, samples) VALUES ('m', map('k', '3'), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }
DROP TABLE ts_total SYNC;
