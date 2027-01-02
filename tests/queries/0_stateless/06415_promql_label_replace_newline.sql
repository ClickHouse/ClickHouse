-- Tags: no-fasttest
-- PromQL needs ANTLR4, which is disabled in the fast-test build.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES ('up', {'team': 'payments\n'}, [(1000, 1)]);

SELECT tags FROM prometheusQuery(ts, 'label_replace(up, "owner", "$1", "team", "([a-z]+).*")', 1000);
SELECT tags FROM prometheusQuery(ts, 'label_replace(up, "owner", "$1", "team", "(?-s)([a-z]+).*")', 1000);

DROP TABLE ts;
