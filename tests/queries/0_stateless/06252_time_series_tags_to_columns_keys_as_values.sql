-- `tags_to_columns` can be written as an array of keys when every column is named as its tag,
-- as an array or as the text of an array. The array is stored as the map.

SET enable_time_series_table = 1;

CREATE TABLE ts_keys ENGINE = TimeSeries SETTINGS tags_to_columns = ['job', 'instance'];
CREATE TABLE ts_keys_text ENGINE = TimeSeries SETTINGS tags_to_columns = '[''job'', ''instance'']';
CREATE TABLE ts_keys_empty ENGINE = TimeSeries SETTINGS tags_to_columns = [];

SELECT name, extract(create_table_query, 'tags_to_columns = (\{[^}]*\})')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'ts_keys%' ORDER BY name;

CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS tags_to_columns = [1, 2]; -- { serverError BAD_ARGUMENTS }

DROP TABLE ts_keys_empty;
DROP TABLE ts_keys_text;
DROP TABLE ts_keys;
