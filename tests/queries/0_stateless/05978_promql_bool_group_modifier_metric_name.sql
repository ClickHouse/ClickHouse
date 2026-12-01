-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

DROP TABLE IF EXISTS ts_bool_group;

SET allow_experimental_time_series_table = 1;

CREATE TABLE ts_bool_group ENGINE = TimeSeries;

INSERT INTO ts_bool_group (metric_name, tags, samples) VALUES
    ('foo', {'size':'l'}, [(toDateTime64(100, 3), 4.)]),
    ('bar', {'size':'l','shape':'circle'}, [(toDateTime64(100, 3), 3.)]);

SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_right(__name__) bar', 100);
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_left(__name__) bar', 100);
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool ignoring(shape) group_right(__name__) bar', 100);
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'abs(foo) >= bool on(size) group_right(__name__) bar', 100);
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo >= bool on(size) group_right bar', 100);
SELECT tags, value FROM prometheusQuery('ts_bool_group', 'foo + on(size) group_right(__name__) bar', 100);

DROP TABLE ts_bool_group;
