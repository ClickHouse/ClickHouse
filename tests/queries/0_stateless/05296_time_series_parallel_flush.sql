-- Tags: no-async-insert, no-random-settings
-- A TimeSeries insert finishes the tags table, then writes the samples and recent samples tables.
-- A failed samples write leaves recent samples and dependent views empty.
-- Strict insert block limits still split a block that covers too many partitions.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP VIEW IF EXISTS ext_samples_mv, pq_mv, ts_outer_mv, fail_mv, view_recent_mv, mem_samples_parquet_mv, adm_sec_mv;
DROP TABLE IF EXISTS ts, ts_ext, ts_ext_tags, ts_ext_samples, ts_ext_recent, ext_samples_dest, ts_pq, pq_tags, pq_smp, pq_dest, ts_outer_dest, ts_fail, fail_mv_dest, ts_part, ts_def, ts_view_barrier, ts_vb_tags, ts_vb_samples, ts_vb_recent, view_dest, ts_mem, ts_mem_tags, ts_mem_samples, ts_mem_recent, mem_samples_parquet, ts_strict, ts_strict_recent, ts_parts, ts_total, ts_adm_alias, adm_alias_ref, adm_alias_smp, ts_adm_sec, adm_sec_smp, adm_sec_dest;

SELECT '--- an insert writes the same rows to the tags, samples and recent samples tables ---';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000 METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.), (toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 2 MINUTE, 2.)]), ('m', map('env', 'dev'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 3 MINUTE, 3.)]);
SELECT metric_name, tags['env'] AS env FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY env;
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY value;
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts'));

SELECT '--- inner target tables get the same rows ---';
CREATE TABLE ts_ext_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String), CONSTRAINT c CHECK if(metric_name = 'bad_tags', sleepEachRow(0.2) != 0, 1)) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE ts_ext_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_ext_recent (id UUID, timestamp DateTime64(3), value Float64, CONSTRAINT c CHECK value != 2000) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_ext ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000 SAMPLES ts_ext_samples RECENT SAMPLES ts_ext_recent TAGS ts_ext_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT metric_name, tags['env'] AS env FROM ts_ext_tags ORDER BY env;
SELECT value FROM ts_ext_samples ORDER BY value;
SELECT value FROM ts_ext_recent ORDER BY value;

SELECT '--- a failed tags write rejects the bad metric name ---';
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('bad_tags', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 10.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_tags';
SELECT count() FROM timeSeriesTimeRanges({CLICKHOUSE_DATABASE:Identifier}.ts_ext);
SELECT count() FROM ts_ext_samples WHERE value = 10;
SELECT count() FROM ts_ext_recent WHERE value = 10;

SELECT '--- a failed recent samples write rejects the bad value after the tags are committed ---';
INSERT INTO ts_ext (metric_name, tags, samples) VALUES ('bad_recent', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 2000.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_ext_tags WHERE metric_name = 'bad_recent';
SELECT count() FROM ts_ext_recent WHERE value = 2000;

SELECT '--- an insert after a failure still writes all three tables ---';
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('env', 'stage'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 4 MINUTE, 5.)]);
SELECT metric_name, tags['env'] AS env FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) WHERE tags['env'] = 'stage';
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY value;
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts'));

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

SELECT '--- a materialized view to File(Parquet) keeps every block ---';
CREATE TABLE pq_tags (id UUID, metric_name String, tags Map(String, String)) ENGINE = Memory;
CREATE TABLE pq_smp (id UUID, timestamp DateTime64(3), value Float64) ENGINE = Memory;
CREATE TABLE pq_dest (metric_name String) ENGINE = File(Parquet);
CREATE MATERIALIZED VIEW pq_mv TO pq_dest AS SELECT metric_name FROM pq_tags;
CREATE TABLE ts_pq ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES pq_smp TAGS pq_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_pq (metric_name, tags, samples) SETTINGS max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('a', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 1.)]), ('b', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 2.)]), ('c', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 3.)]);
SELECT metric_name FROM pq_dest ORDER BY metric_name;
INSERT INTO ts_pq (metric_name, tags, samples) SETTINGS engine_file_truncate_on_insert = 1, max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('d', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 4.)]), ('e', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 5.)]), ('f', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 6.)]);
SELECT metric_name FROM pq_dest ORDER BY metric_name;

SELECT '--- a materialized view on the time series table receives the inserted rows ---';
CREATE TABLE ts_outer_dest (metric_name String) ENGINE = Memory;
CREATE MATERIALIZED VIEW ts_outer_mv TO ts_outer_dest AS SELECT metric_name FROM ts;
INSERT INTO ts (metric_name, tags, samples) VALUES ('mv', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 7.)]);
SELECT metric_name FROM ts_outer_dest;

SELECT '--- a failed samples write leaves no recent rows and no view rows ---';
CREATE TABLE ts_fail ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, store_time_ranges = 0 SAMPLES INNER COLUMNS (guard SimpleAggregateFunction(max, UInt8) MATERIALIZED throwIf(arrayExists(x -> x.2 >= 40, samples), 'bad')) TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
CREATE TABLE fail_mv_dest (metric_name String) ENGINE = Memory;
CREATE MATERIALIZED VIEW fail_mv TO fail_mv_dest AS SELECT metric_name FROM ts_fail;
INSERT INTO ts_fail (metric_name, tags, samples) VALUES ('ok', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
INSERT INTO ts_fail (metric_name, tags, samples) VALUES ('bad', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 42.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_fail) WHERE metric_name = 'bad';
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_fail) WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_fail')) AND arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad';
SELECT metric_name FROM fail_mv_dest ORDER BY metric_name;
SELECT '--- max_threads = 1 ---';
INSERT INTO ts_fail (metric_name, tags, samples) SETTINGS max_threads = 1 VALUES ('bad_sync', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 41.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_fail) WHERE arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_fail')) AND arrayExists(x -> x.2 >= 40, samples);
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad_sync';
SELECT '--- a later block failure leaves no recent rows for that block ---';
INSERT INTO ts_fail (metric_name, tags, samples) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0, max_insert_block_size = 1 SELECT if(number = 0, 'good_block', 'bad_block'), map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, if(number = 0, toFloat64(1), toFloat64(42)))] FROM numbers(2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_fail) ORDER BY value;
SELECT arrayJoin(arrayMap(x -> x.2, samples)) AS value FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_fail')) ORDER BY value;
SELECT count() FROM fail_mv_dest WHERE metric_name = 'bad_block';

SELECT '--- a partitioned recent target keeps no rows when samples fail ---';
CREATE TABLE ts_part ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, store_time_ranges = 0, recent_samples_partition_by = 'toDate(bucket)' SAMPLES INNER COLUMNS (guard SimpleAggregateFunction(max, UInt8) MATERIALIZED throwIf((sleepEachRow(0.3) + arrayExists(x -> x.2 >= 40, samples)) != 0, 'bad')) TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_part (metric_name, tags, samples) SETTINGS max_insert_delayed_streams_for_parallel_write = 0 VALUES ('m', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 42.), (toDateTime64('2020-01-02 00:00:00', 3), 43.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_part);
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_part'));
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_part')) AND arrayExists(x -> x.2 = 42, samples);
SELECT '--- max_insert_delayed_streams_for_parallel_write = 6 ---';
INSERT INTO ts_part (metric_name, tags, samples) SETTINGS max_insert_delayed_streams_for_parallel_write = 6 VALUES ('m6', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 42.), (toDateTime64('2020-01-02 00:00:00', 3), 43.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_part);
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_part'));
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_part')) AND arrayExists(x -> x.2 = 42, samples);

SELECT '--- a recent target stores a default column ---';
CREATE TABLE ts_def ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, store_time_ranges = 0 RECENT SAMPLES INNER COLUMNS (extra UInt8 DEFAULT 7) RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS allow_dimensions_outside_sorting_key = 1 TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_def (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT extra FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_def'));

SELECT '--- rejected sample ---';
CREATE TABLE ts_vb_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) ENGINE = Memory;
CREATE TABLE ts_vb_samples (id UUID, timestamp DateTime64(3), value Float64, CONSTRAINT c CHECK sleepEachRow(0.5) = 0 AND value < 40) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_vb_recent (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_view_barrier ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000, store_time_ranges = 0 SAMPLES ts_vb_samples RECENT SAMPLES ts_vb_recent TAGS ts_vb_tags METRIC FAMILIES INNER ENGINE = Memory;
CREATE TABLE view_dest (timestamp DateTime64(3)) ENGINE = Memory;
CREATE MATERIALIZED VIEW view_recent_mv TO view_dest AS SELECT timestamp FROM ts_vb_recent;
INSERT INTO ts_view_barrier (metric_name, tags, samples) SETTINGS max_threads = 4, parallel_view_processing = 1, max_block_size = 1 VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 42.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_vb_samples;
SELECT count() FROM ts_vb_recent;
SELECT count() FROM view_dest;
SELECT '--- accepted sample ---';
INSERT INTO ts_view_barrier (metric_name, tags, samples) SETTINGS max_threads = 4, parallel_view_processing = 1, max_block_size = 1 VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT count() FROM ts_vb_samples;
SELECT count() FROM ts_vb_recent;
SELECT count() FROM view_dest;

SELECT '--- an external Memory tags target rejects a bad metric name ---';
CREATE TABLE ts_mem_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String), CONSTRAINT c CHECK metric_name != 'bad') ENGINE = Memory;
CREATE TABLE ts_mem_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_mem_recent (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_mem ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 864000, store_time_ranges = 0 SAMPLES ts_mem_samples RECENT SAMPLES ts_mem_recent TAGS ts_mem_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_mem (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 1.)]);
SELECT count() FROM ts_mem_tags;
SELECT count() FROM ts_mem_samples;
SELECT count() FROM ts_mem_recent;
INSERT INTO ts_mem (metric_name, tags, samples) VALUES ('bad', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 2.)]); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM ts_mem_tags WHERE metric_name = 'bad';
SELECT count() FROM ts_mem_samples WHERE value = 2;
SELECT count() FROM ts_mem_recent WHERE value = 2;
CREATE TABLE mem_samples_parquet (value Float64) ENGINE = File(Parquet);
CREATE MATERIALIZED VIEW mem_samples_parquet_mv TO mem_samples_parquet AS SELECT value FROM ts_mem_samples;
INSERT INTO ts_mem (metric_name, tags, samples) SETTINGS max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('bad', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 3.)]); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO ts_mem (metric_name, tags, samples) SETTINGS max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('ok1', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 4.)]), ('ok2', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 5.)]);
SELECT count() FROM ts_mem_samples WHERE value = 3;
SELECT value FROM mem_samples_parquet ORDER BY value;
INSERT INTO ts_mem (metric_name, tags, samples) SETTINGS engine_file_truncate_on_insert = 1, max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('ok3', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 6.)]), ('ok4', map('env', 'prod'), [(toDateTime64(toStartOfHour(now64(3)), 3) + INTERVAL 1 MINUTE, 7.)]);
SELECT value FROM mem_samples_parquet ORDER BY value;

SET use_strict_insert_block_limits = 1, max_insert_block_size = 2, min_insert_block_size_rows = 2, min_insert_block_size_bytes = 0, max_partitions_per_insert_block = 2;
SELECT '--- four days in one series are written as blocks of two rows ---';
CREATE TABLE ts_strict ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0, samples_partition_by = 'toDate(bucket)' TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_strict (metric_name, tags, samples) VALUES ('m1', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_strict);
SELECT '--- the same insert with one thread ---';
INSERT INTO ts_strict (metric_name, tags, samples) SETTINGS max_threads = 1 VALUES ('m2', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_strict);
SELECT '--- the same insert with a recent samples table ---';
CREATE TABLE ts_strict_recent ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 864000, store_time_ranges = 0, samples_partition_by = 'toDate(bucket)', recent_samples_partition_by = 'toDate(bucket)' TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_strict_recent (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [('2027-01-01 00:00:00.000', 1.), ('2027-01-02 00:00:00.000', 2.), ('2027-01-03 00:00:00.000', 3.), ('2027-01-04 00:00:00.000', 4.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_strict_recent);
SELECT count() FROM merge({CLICKHOUSE_DATABASE:String}, '^\\.inner_id\\.recentsamples\\.') WHERE _table = '.inner_id.recentsamples.' || toString((SELECT uuid FROM system.tables WHERE database = {CLICKHOUSE_DATABASE:String} AND name = 'ts_strict_recent'));
SET use_strict_insert_block_limits = 0;

SELECT '--- part-count admission is checked once per insert ---';
CREATE TABLE ts_parts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS parts_to_delay_insert = 0, parts_to_throw_insert = 2, max_bytes_to_merge_at_max_space_in_pool = 1 TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_parts (metric_name, tags, samples) SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT 'm', map('k', toString(number)), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_parts);
INSERT INTO ts_parts (metric_name, tags, samples) VALUES ('m', map('k', '3'), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }
CREATE TABLE ts_total ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_parts_in_total = 2, parts_to_delay_insert = 0, max_bytes_to_merge_at_max_space_in_pool = 1 TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_total (metric_name, tags, samples) SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT 'm', map('k', toString(number)), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_total);
INSERT INTO ts_total (metric_name, tags, samples) VALUES ('m', map('k', '3'), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }
CREATE TABLE adm_alias_smp (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp) SETTINGS parts_to_delay_insert = 0, parts_to_throw_insert = 2, max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE adm_alias_ref ENGINE = Alias('adm_alias_smp');
CREATE TABLE ts_adm_alias ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES adm_alias_ref TAGS ts_vb_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_adm_alias (metric_name, tags, samples) SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT concat('m', toString(number)), map(), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(value)) FROM adm_alias_smp;
INSERT INTO ts_adm_alias (metric_name, tags, samples) VALUES ('m3', map(), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }
CREATE TABLE adm_sec_smp (id UUID, timestamp DateTime64(3), value Float64) ENGINE = Memory;
CREATE TABLE adm_sec_dest (value Float64) ENGINE = MergeTree ORDER BY value SETTINGS parts_to_delay_insert = 0, parts_to_throw_insert = 2, max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE MATERIALIZED VIEW adm_sec_mv TO adm_sec_dest SQL SECURITY NONE AS SELECT value FROM adm_sec_smp;
CREATE TABLE ts_adm_sec ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES adm_sec_smp TAGS ts_vb_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_adm_sec (metric_name, tags, samples) SETTINGS max_threads = 1, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT concat('s', toString(number)), map(), [(toDateTime64('2027-01-01 00:00:00', 3), toFloat64(number))] FROM numbers(3);
SELECT arraySort(groupArray(value)) FROM adm_sec_dest;
INSERT INTO ts_adm_sec (metric_name, tags, samples) VALUES ('s3', map(), [(toDateTime64('2027-01-01 00:00:00', 3), 3.)]); -- { serverError TOO_MANY_PARTS }

DROP VIEW IF EXISTS ext_samples_mv, pq_mv, ts_outer_mv, fail_mv, view_recent_mv, mem_samples_parquet_mv, adm_sec_mv;
DROP TABLE IF EXISTS ts, ts_ext, ts_ext_tags, ts_ext_samples, ts_ext_recent, ext_samples_dest, ts_pq, pq_tags, pq_smp, pq_dest, ts_outer_dest, ts_fail, fail_mv_dest, ts_part, ts_def, ts_view_barrier, ts_vb_tags, ts_vb_samples, ts_vb_recent, view_dest, ts_mem, ts_mem_tags, ts_mem_samples, ts_mem_recent, mem_samples_parquet, ts_strict, ts_strict_recent, ts_parts, ts_total, ts_adm_alias, adm_alias_ref, adm_alias_smp, ts_adm_sec, adm_sec_smp, adm_sec_dest;
