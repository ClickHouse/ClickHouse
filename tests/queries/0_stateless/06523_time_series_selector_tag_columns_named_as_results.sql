-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` with `return_columns = 'tag_name'` or `'tag_value'` returns a column of that name.
-- The columns of the tags table can have these names too, and a matcher must filter by the column of the table.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_tag_same_names;

CREATE TABLE ts_tag_same_names ENGINE = TimeSeries
SETTINGS version = 12, tags_to_columns = {'tag_name': 'tag_name', 'env': 'tag_value', 'zone': '_tag_value'}, recent_samples_ttl_seconds = 0;

INSERT INTO ts_tag_same_names (metric_name, tags, samples) VALUES
    ('up', {'env': 'x', 'zone': 'z1', 'tag_name': 'p', 'job': 'a'}, [(toDateTime64(100, 3), 1.)]),
    ('up', {'env': 'y', 'zone': 'z2', 'tag_name': 'q', 'job': 'b', 'rack': 'r'}, [(toDateTime64(100, 3), 2.)]);

SELECT '-- tag_value: matchers on the columns `tag_value` and `_tag_value`';
SELECT tag_value FROM timeSeriesSelector(ts_tag_same_names, '{env="x",zone="z1"}', return_columns = 'tag_value', tag_name = 'job');
SELECT '-- tag_value: the matcher is not applied to the returned values';
SELECT count() FROM timeSeriesSelector(ts_tag_same_names, '{env="a"}', return_columns = 'tag_value', tag_name = 'job');
SELECT '-- tag_value: with a time range';
SELECT tag_value FROM timeSeriesSelector(ts_tag_same_names, '{env="x",zone="z1"}', min_time = 50, max_time = 150, return_columns = 'tag_value', tag_name = 'job');
SELECT '-- tag_value: the values of the column `tag_value`';
SELECT tag_value FROM timeSeriesSelector(ts_tag_same_names, '{tag_name="p"}', return_columns = 'tag_value', tag_name = 'env');
SELECT '-- tag_name: a matcher on the column `tag_name`';
-- Only the other time series has the tag `rack`, so it must not be returned.
SELECT tag_name FROM timeSeriesSelector(ts_tag_same_names, '{tag_name="p"}', return_columns = 'tag_name') ORDER BY tag_name;

DROP TABLE ts_tag_same_names;
