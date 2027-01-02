-- An unknown setting name in the engine of a later inner table is refused before the first inner table is created,
-- so the failed `CREATE` leaves none of them behind.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;

CREATE TABLE ts ENGINE = TimeSeries
METRICS ENGINE = MergeTree ORDER BY metric_family SETTINGS bad = DEFAULT; -- { serverError UNKNOWN_SETTING }

CREATE TABLE ts ENGINE = TimeSeries
METRICS ENGINE = MergeTree ORDER BY metric_family SETTINGS param_bad = 1; -- { serverError UNKNOWN_SETTING }

CREATE TABLE ts ENGINE = TimeSeries
METRICS ENGINE = MergeTree ORDER BY metric_family SETTINGS bad = 1; -- { serverError UNKNOWN_SETTING }

SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.inner');

SET throw_on_unknown_storage_setting = 0;
CREATE TABLE ts ENGINE = TimeSeries
METRICS ENGINE = MergeTree ORDER BY metric_family SETTINGS bad = DEFAULT;
SELECT count() > 1 FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.inner');

DROP TABLE ts;
