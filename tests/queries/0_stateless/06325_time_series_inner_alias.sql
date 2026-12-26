SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;

-- Keep the alias out of the sorting key so that the engine itself must reject it.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 10
SAMPLES INNER COLUMNS (id UInt64 ALIAS 0)
SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp; -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 10
SAMPLES INNER COLUMNS (timestamp DateTime64(3) ALIAS now64(3))
SAMPLES INNER ENGINE = MergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 10
SAMPLES INNER COLUMNS (value Float64 ALIAS 1.); -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries
SAMPLES INNER COLUMNS (id UInt64 ALIAS 0); -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries
TAGS INNER COLUMNS (metric_name String ALIAS 'x'); -- { serverError INCORRECT_QUERY }

CREATE TABLE ts ENGINE = TimeSeries
METRIC FAMILIES INNER COLUMNS (help String ALIAS 'x'); -- { serverError INCORRECT_QUERY }

-- Explicit values override defaults, and extra columns may be aliases.
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 10
SAMPLES INNER COLUMNS (id UInt64, value Float64 DEFAULT 0, doubled Float64 ALIAS value * 2)
SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp;

INSERT INTO ts (metric_name, samples) VALUES ('x', [(toDateTime64(100, 3), 1.)]);
SELECT value FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
DROP TABLE ts;
