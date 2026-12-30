-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` with 'id_tags' returns one row per time series even if the tags table has several rows of it
-- (a `ReplacingMergeTree` keeps them until a merge, a `MergeTree` keeps them all).

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_duplicate;

-- Version 12 is the latest version whose tags table stores one row per time series (version 13 and later store a row per time bucket).
CREATE TABLE ts_duplicate ENGINE = TimeSeries
SETTINGS version = 12, store_time_ranges = 0, recent_samples_ttl_seconds = 0, tags_deduplication_cache_size_bytes = 0
TAGS ENGINE = MergeTree ORDER BY (metric_name, id);

INSERT INTO ts_duplicate (metric_name, tags, samples) VALUES ('m', {}, [(toDateTime64(100, 3), 1.)]);
INSERT INTO ts_duplicate (metric_name, tags, samples) VALUES ('m', {}, [(toDateTime64(200, 3), 2.)]);

-- Parallel replicas are disabled for the query with `timeSeriesTags`: the initiator sends its argument to the replicas
-- unqualified, so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT '-- the tags table has two rows of the time series';
SELECT count(), uniqExact(id) FROM timeSeriesTags(ts_duplicate) WHERE metric_name = 'm' SETTINGS enable_parallel_replicas = 0;

SELECT '-- tags';
SELECT count(), uniqExact(id), any(tags) FROM timeSeriesSelector(ts_duplicate, 'm', min_time = 0, max_time = 500, return_columns = 'id_tags');

SELECT '-- tags joined with samples';
SELECT s.tags, sum(arraySum(x -> x.2, d.samples))
FROM timeSeriesSelector(ts_duplicate, 'm', min_time = 0, max_time = 500, return_columns = 'id_samples', store_tags_in_context = false) AS d
INNER JOIN timeSeriesSelector(ts_duplicate, 'm', min_time = 0, max_time = 500, return_columns = 'id_tags') AS s ON d.id = s.id
GROUP BY s.tags;

DROP TABLE ts_duplicate;