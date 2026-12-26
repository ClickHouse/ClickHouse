-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` with `store_tags_in_context = true` returns `id` with the declared id type
-- when that type contains `LowCardinality`.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_lc;
DROP TABLE IF EXISTS ts13;

CREATE TABLE ts_lc ENGINE = TimeSeries TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UUID)));
CREATE TABLE ts13 ENGINE = TimeSeries SETTINGS version = 13;

INSERT INTO ts_lc (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.)]);
INSERT INTO ts_lc (metric_name, tags, samples) VALUES ('m', map('host', 'h2'), [(toDateTime64(100, 3), 2.)]);
INSERT INTO ts13 (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.)]);
INSERT INTO ts13 (metric_name, tags, samples) VALUES ('m', map('host', 'h2'), [(toDateTime64(100, 3), 2.)]);

SELECT '-- ts_lc';
SELECT toTypeName(id), toColumnTypeName(id) FROM timeSeriesSelector(ts_lc, 'm', store_tags_in_context = true) LIMIT 1;
SELECT DISTINCT timeSeriesIdToTags((SELECT id FROM numbers(10) LIMIT 1)) = tags FROM timeSeriesSelector(ts_lc, 'm', store_tags_in_context = true);
SELECT timeSeriesIdToTags(id) = tags FROM timeSeriesSelector(ts_lc, 'm', store_tags_in_context = true) ORDER BY tags;

SELECT '-- ts13';
SELECT toTypeName(id), toColumnTypeName(id) FROM timeSeriesSelector(ts13, 'm', store_tags_in_context = true) LIMIT 1;
SELECT DISTINCT timeSeriesIdToTags((SELECT id FROM numbers(10) LIMIT 1)) = tags FROM timeSeriesSelector(ts13, 'm', store_tags_in_context = true);
SELECT timeSeriesIdToTags(id) = tags FROM timeSeriesSelector(ts13, 'm', store_tags_in_context = true) ORDER BY tags;

DROP TABLE ts_lc;
DROP TABLE ts13;
