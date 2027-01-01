-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A group with a single string, like `(c)`, `()` or `(?:)`, only extends the strings before it,
-- so a regex with many such groups is still a list of values and matches the same series as the regex does.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS rx_single;
CREATE TABLE rx_single ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

INSERT INTO rx_single (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]),
    ('a_total', {'job':'api-prod'}, [(1000, 2.)]),
    ('a_total', {'job':'api-stg'}, [(1000, 3.)]),
    ('a_total', {'job':'web-prod'}, [(1000, 4.)]),
    ('a_total', {'instance':'x'}, [(1000, 7.)]),
    ('b_total', {'job':'api'}, [(1000, 5.)]),
    ('c_total', {'job':'api'}, [(1000, 6.)]);

SELECT '-- a group with a single string extends the strings before it';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job=~"a(p)i"}', 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job=~"(api|web)(-prod)"}', 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job=~"(api|web)(?:-)(prod)"}', 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job=~"api()(-stg|)(?:)"}', 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job=~"()"}', 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx_single, 'a_total{job!~"(api)(-)((prod))"}', 1000) ORDER BY value);

-- The primary key checks run without parallel replicas: they are about the plan of this server, not of a remote replica.
SELECT '-- a metric name regex with such groups reads the tags table by its primary key';
CREATE TABLE review_rx_single ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO review_rx_single (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]),
    ('b_total', {'job':'api'}, [(1000, 2.)]),
    ('c_total', {'job':'api'}, [(1000, 3.)]);
SELECT count() FROM timeSeriesSelector(rx_single, '{__name__=~"(a|b)(_)(total)()"}', min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
SELECT count() FROM timeSeriesSelector(review_rx_single, '{__name__=~"(a|b)(_)(total)()"}', return_columns = 'tags') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
SELECT count() FROM timeSeriesSelector(rx_single, '{__name__=~"(c)(?:_total)"}', min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
SELECT count() FROM timeSeriesSelector(review_rx_single, '{__name__=~"(c)(?:_total)"}', return_columns = 'tags') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
DROP TABLE review_rx_single;

SELECT '-- many groups with a single string after a long list of long strings';
SELECT count() FROM timeSeriesSelector(rx_single, concat('{__name__=~"(a|b)_total', repeat('()', 2000), '"}'), min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
SELECT count() FROM timeSeriesSelector(rx_single, concat('{__name__=~"(a|b|', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(98)), '|'), ')_tot', repeat('(?:)', 1000), '(a)(l)"}'), min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
SELECT count() FROM timeSeriesSelector(rx_single, concat('{__name__=~"(', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(100)), '|'), ')', repeat('y', 2000), repeat('(?:b)', 1000), '"}'), min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;

SELECT '-- a single string after more than 100 strings keeps the regex';
SELECT count() FROM timeSeriesSelector(rx_single, concat('{__name__=~"(a|b|', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(150)), '|'), ')(_total)"}'), min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value');
-- More than 100 alternatives keeps the regex (no expansion into an IN list); the ids come from a tags table subquery, so the samples read still uses its primary key.
SELECT count() FROM timeSeriesSelector(rx_single, concat('{__name__=~"(a|b|', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(150)), '|'), ')(_total)"}'), min_time = 0, max_time = 2000, return_columns = 'timestamp_and_value') SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;

DROP TABLE rx_single;
