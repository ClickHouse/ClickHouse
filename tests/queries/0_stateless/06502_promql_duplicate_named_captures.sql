-- Tags: no-fasttest
-- PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('job', 'api-east'), [(toDateTime64(100, 3), 1)]),
    ('m', map('job', 'east-api'), [(toDateTime64(100, 3), 2)]);

-- Either alternative can supply the region.
SELECT tags, value FROM prometheusQuery(ts, 'sum by (region) (label_replace(m, "region", "$r", "job", "api-(?P<r>.+)|(?P<r>.+)-api"))', time = 100)
ORDER BY tags;

DROP TABLE ts;

-- Named references use the first participating group, even if it matched an empty string.
-- Numeric references always refer to their own group.
SELECT job, timeSeriesReplaceTag(map('job', job), 'dst', '${r}/$1/$2', 'job', '(?P<r>.*):(?P<r>.+)|(?P<r>.+)')['dst']
FROM values('job String', 'east:west', ':west', 'west')
ORDER BY job;
