-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A bool comparison drops __name__, but group_left(__name__) or group_right(__name__) copies it back from the one side.

DROP TABLE IF EXISTS ts_bool_group;

SET allow_experimental_time_series_table = 1;

CREATE TABLE ts_bool_group ENGINE = TimeSeries;

INSERT INTO ts_bool_group (metric_name, tags, samples) VALUES
    ('foo', {'size':'l'}, [(toDateTime64(100, 3), 4.)]),
    ('bar', {'size':'l','shape':'circle'}, [(toDateTime64(100, 3), 3.)]);

SELECT 'bool group_right(__name__) keeps the name of the one side';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_right(__name__) bar', time = 100);
SELECT 'bool group_left(__name__) keeps the name of the one side';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_left(__name__) bar', time = 100);
SELECT 'bool ignoring() group_right(__name__) keeps the name of the one side';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool ignoring(shape) group_right(__name__) bar', time = 100);
SELECT 'no name when the one side has none';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'abs(foo) >= bool on(size) group_right(__name__) bar', time = 100);
SELECT 'no name without group_right(__name__)';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_right bar', time = 100);
SELECT 'arithmetic group_right(__name__) is unchanged';
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo + on(size) group_right(__name__) bar', time = 100);

DROP TABLE ts_bool_group;
