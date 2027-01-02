-- Tags: no-fasttest
-- PromQL needs ANTLR4, which is disabled in the fast-test build.
SET allow_experimental_time_series_table = 1;
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('latency', '250'), [(toDateTime64(100, 3), 1)]);

-- $1µs is one unknown group name. Braces separate the capture from the unit.
SELECT tags FROM prometheusQuery(ts, 'label_replace(m, "dst", "$1µs", "latency", "(.*)")', 100);
SELECT tags FROM prometheusQuery(ts, 'label_replace(m, "dst", "${1}µs", "latency", "(.*)")', 100);

DROP TABLE ts;

-- An Arabic-Indic digit extends the name. A degree sign ends it.
SELECT timeSeriesReplaceTag(map('src', '25'), 'dst', '[$1٢][$1°C]', 'src', '(.*)')['dst'];
