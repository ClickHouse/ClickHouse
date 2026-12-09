-- Tags: no-async-insert, no-random-settings
-- One insert_deduplication_token covers several input blocks, and a repeat adds no rows.
-- Identical blocks without a token stay distinct, including through an Alias target with a dependent view.
-- A failed block keeps its token, and a retry fills the gap.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP VIEW IF EXISTS ts_alias_mv;
DROP TABLE IF EXISTS ts_dedup, ts_tokenless, ts_partial, ts_alias, ts_alias_samples_ref, ts_alias_samples, ts_alias_tags, ts_alias_dest;

SELECT '--- three blocks with one token reach the tags and samples tables ---';
CREATE TABLE ts_dedup ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS non_replicated_deduplication_window = 100, max_bytes_to_merge_at_max_space_in_pool = 1
TAGS INNER ENGINE = ReplacingMergeTree SETTINGS non_replicated_deduplication_window = 100 METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_dedup (metric_name, tags, samples) SETTINGS insert_deduplication_token = 'batch', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('s0', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 0.)]), ('s1', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('s2', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);

SELECT '--- the same token inserts no duplicate rows ---';
INSERT INTO ts_dedup (metric_name, tags, samples) SETTINGS insert_deduplication_token = 'batch', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('s0', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 0.)]), ('s1', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('s2', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);

SELECT '--- a different token inserts the samples again ---';
INSERT INTO ts_dedup (metric_name, tags, samples) SETTINGS insert_deduplication_token = 'batch2', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('s0', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 0.)]), ('s1', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('s2', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_dedup);

SELECT '--- three identical blocks without a token all land ---';
CREATE TABLE ts_tokenless ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS non_replicated_deduplication_window = 100, max_bytes_to_merge_at_max_space_in_pool = 1
TAGS INNER ENGINE = ReplacingMergeTree SETTINGS non_replicated_deduplication_window = 100 METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_tokenless (metric_name, tags, samples) SETTINGS deduplicate_insert = 'enable', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);

SELECT '--- a different insert is not collapsed ---';
INSERT INTO ts_tokenless (metric_name, tags, samples) SETTINGS deduplicate_insert = 'enable', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('other', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 9.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);

SELECT '--- a retry of the first insert adds no rows ---';
INSERT INTO ts_tokenless (metric_name, tags, samples) SETTINGS deduplicate_insert = 'enable', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('same', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tokenless);

SELECT '--- the failing insert keeps tags for the committed blocks ---';
SET SQL_reject_two = 1;
CREATE TABLE ts_partial ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, store_time_ranges = 0
SAMPLES INNER COLUMNS (guard SimpleAggregateFunction(max, UInt8) MATERIALIZED throwIf(getSetting('SQL_reject_two') = 1 AND arrayExists(x -> x.2 = 2, samples), 'bad'))
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS non_replicated_deduplication_window = 100, max_bytes_to_merge_at_max_space_in_pool = 1
TAGS INNER ENGINE = ReplacingMergeTree SETTINGS non_replicated_deduplication_window = 100 METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_partial (metric_name, tags, samples) SETTINGS insert_deduplication_token = 'batch', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('a', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('b', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 2.)]), ('c', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 3.)]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT arraySort(groupArray(metric_name)) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_partial);

SELECT '--- the same token inserts the rejected block after the constraint is gone ---';
SET SQL_reject_two = 0;
INSERT INTO ts_partial (metric_name, tags, samples) SETTINGS insert_deduplication_token = 'batch', max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('a', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 1.)]), ('b', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 2.)]), ('c', map('env', 'prod'), [(toDateTime64('2020-01-01 00:00:00', 3), 3.)]);
SELECT arraySort(groupArray(samples[1].2)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_partial);
SELECT arraySort(groupArray(metric_name)) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_partial);
SELECT metric_name FROM {CLICKHOUSE_DATABASE:Identifier}.ts_partial ORDER BY metric_name;

SELECT '--- identical blocks through an alias target all reach a deduplicating materialized view ---';
CREATE TABLE ts_alias_tags (id UUID, metric_name String, tags Map(String, String)) ENGINE = ReplacingMergeTree ORDER BY id;
CREATE TABLE ts_alias_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = Memory;
CREATE TABLE ts_alias_samples_ref ENGINE = Alias('ts_alias_samples');
CREATE TABLE ts_alias_dest (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp) SETTINGS non_replicated_deduplication_window = 100, max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE MATERIALIZED VIEW ts_alias_mv TO ts_alias_dest AS SELECT * FROM ts_alias_samples;
CREATE TABLE ts_alias ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 0, store_time_ranges = 0 SAMPLES ts_alias_samples_ref TAGS ts_alias_tags METRIC FAMILIES INNER ENGINE = Memory;
INSERT INTO ts_alias (metric_name, tags, samples) SETTINGS deduplicate_insert = 'enable', deduplicate_blocks_in_dependent_materialized_views = 1, max_threads = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 VALUES ('a', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 1.)]), ('a', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 1.)]), ('a', map(), [(toDateTime64('2026-12-03 00:00:00', 3), 1.)]);
SELECT count() FROM ts_alias_samples;
SELECT count() FROM ts_alias_dest;

DROP VIEW IF EXISTS ts_alias_mv;
DROP TABLE IF EXISTS ts_dedup, ts_tokenless, ts_partial, ts_alias, ts_alias_samples_ref, ts_alias_samples, ts_alias_tags, ts_alias_dest;
