SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS ts_default, ts_opt;

CREATE TABLE ts_default ENGINE = TimeSeries
SETTINGS tags_deduplication_cache_size_bytes = 0, metric_families_deduplication_cache_size_bytes = 0;

SET optimize_on_insert = DEFAULT;

INSERT INTO ts_default (metric_name, tags, samples, metric_family, type, unit, help) VALUES
    ('up', {'job': 'api'}, [(toDateTime64('2099-01-01 00:00:10', 3), 1.), (toDateTime64('2099-01-01 00:00:20', 3), 2.)], 'up', 'gauge', '', 'Target up'),
    ('up', {'job': 'api'}, [(toDateTime64('2099-01-01 00:00:20', 3), 3.), (toDateTime64('2099-01-01 00:00:30', 3), 4.)], 'up', 'gauge', '', 'Target up');

WITH (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_default') AS u
SELECT
    extract(table, '^\\.inner_id\\.([^.]+)\\.') AS target,
    count() AS parts,
    max(level) AS max_level,
    sum(rows) AS rows
FROM system.parts
WHERE database = currentDatabase() AND active AND endsWith(table, u)
GROUP BY target
ORDER BY target;

SELECT metric_name, tags, samples, metric_family, type, unit, help FROM ts_default FINAL;

CREATE TABLE ts_opt ENGINE = TimeSeries
SETTINGS tags_deduplication_cache_size_bytes = 0, metric_families_deduplication_cache_size_bytes = 0;

SET optimize_on_insert = 1;

INSERT INTO ts_opt (metric_name, tags, samples, metric_family, type, unit, help) VALUES
    ('up', {'job': 'api'}, [(toDateTime64('2099-01-01 00:00:10', 3), 1.), (toDateTime64('2099-01-01 00:00:20', 3), 2.)], 'up', 'gauge', '', 'Target up'),
    ('up', {'job': 'api'}, [(toDateTime64('2099-01-01 00:00:20', 3), 3.), (toDateTime64('2099-01-01 00:00:30', 3), 4.)], 'up', 'gauge', '', 'Target up');

WITH (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_opt') AS u
SELECT
    extract(table, '^\\.inner_id\\.([^.]+)\\.') AS target,
    count() AS parts,
    max(level) AS max_level,
    sum(rows) AS rows
FROM system.parts
WHERE database = currentDatabase() AND active AND endsWith(table, u)
GROUP BY target
ORDER BY target;

SELECT metric_name, tags, samples, metric_family, type, unit, help FROM ts_opt FINAL;

DROP TABLE ts_default, ts_opt;
