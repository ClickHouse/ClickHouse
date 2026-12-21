SET allow_experimental_time_series_table = 1;
SET force_primary_key_reverse_order = 0;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_defaults;
DROP TABLE IF EXISTS ts_v15;
DROP TABLE IF EXISTS ts_override;
DROP TABLE IF EXISTS ts_downgrade;
DROP TABLE IF EXISTS ts_upgrade;

SELECT '-- default v16+ inner MergeTree settings';
CREATE TABLE ts_defaults ENGINE = TimeSeries;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS target, extract(engine_full, 'SETTINGS (.*)$') AS settings
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner\_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_defaults'))
  AND name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY target;
SELECT extract(create_table_query, 'METRIC FAMILIES INNER ENGINE = (.*)$')
FROM system.tables WHERE database = currentDatabase() AND name = 'ts_defaults';

INSERT INTO ts_defaults (metric_name, tags, samples) VALUES
    ('cpu_usage', {'job': 'api'}, [(now64(3) - INTERVAL 1 MINUTE, 1.5), (now64(3), 2.5)]);
SELECT metric_name, tags['job'], length(samples) FROM ts_defaults;

SELECT '-- v15 does not receive v16+ inner MergeTree defaults';
CREATE TABLE ts_v15 ENGINE = TimeSeries SETTINGS version = 15;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS target, extract(engine_full, 'SETTINGS (.*)$') AS settings
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner\_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v15'))
  AND name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY target;

SELECT '-- user overrides in INNER SETTINGS win over defaults';
CREATE TABLE ts_override ENGINE = TimeSeries
SAMPLES INNER SETTINGS merge_selector_base = 5, use_primary_key_cache = 0
RECENT SAMPLES INNER SETTINGS prewarm_primary_key_cache = 0, min_partition_age_to_force_merge_seconds = 0
TAGS INNER SETTINGS prewarm_mark_cache = 0, use_const_adaptive_granularity = 0;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS target, extract(engine_full, 'SETTINGS (.*)$') AS settings
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner\_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_override'))
  AND name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY target;

SELECT '-- CREATE TABLE AS downgrading to v15 strips generated defaults and keeps user overrides';
CREATE TABLE ts_downgrade AS ts_override SETTINGS version = 15;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS target, extract(engine_full, 'SETTINGS (.*)$') AS settings
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner\_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_downgrade'))
  AND name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY target;

SELECT '-- CREATE TABLE AS upgrading from v15 adds v16+ defaults';
CREATE TABLE ts_upgrade AS ts_v15;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS target, extract(engine_full, 'SETTINGS (.*)$') AS settings
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner\_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_upgrade'))
  AND name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY target;

DROP TABLE ts_upgrade;
DROP TABLE ts_downgrade;
DROP TABLE ts_override;
DROP TABLE ts_v15;
DROP TABLE ts_defaults;
