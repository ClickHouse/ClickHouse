-- The inner samples tables of a new `TimeSeries` table do not store the column `histograms` or `samples` in a part where
-- it is empty in every row, and a merge of such parts leaves the column out too.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts, ts_16;

-- The long TTL keeps the old samples in the recent samples table.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 3153600000;

CREATE VIEW stored_columns AS
SELECT splitByChar('.', table)[3] AS inner_table, countIf(column = 'samples') > 0 AS stores_samples, countIf(column = 'histograms') > 0 AS stores_histograms
FROM system.parts_columns
WHERE database = currentDatabase() AND active AND (table LIKE '.inner\\_id.samples.%' OR table LIKE '.inner\\_id.recentsamples.%')
GROUP BY inner_table;

SELECT '-- float samples only';
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('n', '1'), [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)]), ('m', map('n', '2'), [(toDateTime64(100, 3), 3.)]);
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('n', '1'), [(toDateTime64(300, 3), 4.)]), ('m', map('n', '3'), [(toDateTime64(100, 3), 5.)]);
OPTIMIZE TABLE ts FINAL;
SELECT * FROM stored_columns ORDER BY inner_table;
SELECT tags['n'] AS n, samples, length(histograms) FROM ts ORDER BY n;

SELECT '-- the same series get native histograms';
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'm', map('n', '1'), CAST([(toDateTime64(400, 3), 7, 7)], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, zero_count_int Int64))');
OPTIMIZE TABLE ts FINAL;
SELECT * FROM stored_columns ORDER BY inner_table;
SELECT tags['n'] AS n, samples, arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM ts ORDER BY n;

DROP TABLE ts;

SELECT '-- native histograms only';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 3153600000;
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'm', map('n', toString(number)), CAST([(toDateTime64(400, 3), 7, 7)], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, zero_count_int Int64))') FROM numbers(2);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'm', map('n', toString(number)), CAST([(toDateTime64(500, 3), 8, 8)], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, zero_count_int Int64))') FROM numbers(2);
OPTIMIZE TABLE ts FINAL;
SELECT * FROM stored_columns ORDER BY inner_table;
SELECT tags['n'] AS n, samples, arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM ts ORDER BY n;

DROP TABLE ts;

SELECT '-- the settings of the inner samples tables are generated from version 17';
CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE ts_16 ENGINE = TimeSeries SETTINGS version = 16;
SELECT name, countSubstrings(create_table_query, 'skip_empty_columns_on_insert = 1, serialization_info_version = \'with_missing_columns\'')
FROM system.tables WHERE database = currentDatabase() AND name IN ('ts', 'ts_16') ORDER BY name;

DROP VIEW stored_columns;
DROP TABLE ts;
DROP TABLE ts_16;
