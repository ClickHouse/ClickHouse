-- `samples_downsampling_periods` is a map of an offset to an interval. It can be written as the map literal or as the list
-- `offset:interval,...`, with the levels in any order, and the table definition stores the map in the order of the offsets.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts_list;
DROP TABLE IF EXISTS ts_map;
DROP TABLE IF EXISTS ts_map_function;
DROP TABLE IF EXISTS ts_map_text;

CREATE TABLE ts_list ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = ' 180d:1h , 30d:5m ';
CREATE TABLE ts_map ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = {'30d': '5m', '180d': '1h'};
CREATE TABLE ts_map_function ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = map('180d', '1h', '30d', '5m');
CREATE TABLE ts_map_text ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = '{''180d'': ''1h'', ''30d'': ''5m''}';

SELECT '-- every form is stored as the map in the order of the offsets';
SELECT name, extract(create_table_query, 'samples_downsampling_periods = (\{[^}]*\})')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'ts\_%' ORDER BY name;

SELECT '-- every form gives the same rules';
SELECT count(), uniqExact(engine_full), any(extractAll(engine_full, 'toIntervalSecond\((\d+)\) GROUP BY')), any(extractAll(engine_full, 'GroupArray\(samples\), (\d+)\)'))
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%';

SELECT '-- altering another setting keeps the stored map';
ALTER TABLE ts_list MODIFY SETTING native_histogram_bucket_limit = 100;
SELECT extract(create_table_query, 'samples_downsampling_periods = (\{[^}]*\})') FROM system.tables WHERE database = currentDatabase() AND name = 'ts_list';

DROP TABLE ts_list;
DROP TABLE ts_map;
DROP TABLE ts_map_function;
DROP TABLE ts_map_text;

SELECT '-- an empty map keeps every sample';
CREATE TABLE ts_empty ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = {};
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.samples.%' AND engine_full LIKE '%GROUP BY%';
DROP TABLE ts_empty;

SELECT '-- invalid values';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = '30d:5m,720h:1h'; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = {'30d': '5m', '30d': '1h'}; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = {'30d': '5m', '180d': '7m'}; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = '30d:5m:1h'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = ':5m'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = '30d:'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_downsampling_periods = '''30d'':''5m'''; -- { serverError BAD_ARGUMENTS }
