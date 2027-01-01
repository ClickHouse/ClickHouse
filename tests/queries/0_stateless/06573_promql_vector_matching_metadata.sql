-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

DROP TABLE IF EXISTS ts_metadata;
SET allow_experimental_time_series_table = 1;
CREATE TABLE ts_metadata ENGINE = TimeSeries;

INSERT INTO ts_metadata (metric_name, tags, samples) VALUES
    ('disk_free_bytes', {'__type__':'gauge','__unit__':'bytes','mountpoint':'/data'}, [(toDateTime64(100, 3), 5)]),
    ('disk_size_bytes', {'__type__':'gauge','__unit__':'bytes','mountpoint':'/data'}, [(toDateTime64(100, 3), 100)]),
    ('disk_readonly', {'__type__':'gauge','mountpoint':'/data'}, [(toDateTime64(100, 3), 0)]),
    ('disk_readonly', {'__type__':'gauge','mountpoint':'/home'}, [(toDateTime64(100, 3), 1)]),
    ('writes_total', {'__type__':'counter','device':'sda','mountpoint':'/data'}, [(toDateTime64(100, 3), 8)]);

-- Low free space on a writable disk. Only the mountpoint identifies the result.
SELECT tags, value FROM prometheusQuery('ts_metadata', 'disk_free_bytes / disk_size_bytes < 0.1 and disk_readonly == 0', 100);

-- The unit filter belongs to the left selector only. Set operators keep the original labels.
SELECT tags, value FROM prometheusQuery('ts_metadata', 'disk_free_bytes{__unit__="bytes"} and disk_readonly', 100);
SELECT count() FROM prometheusQuery('ts_metadata', 'disk_free_bytes unless disk_readonly', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata', 'disk_free_bytes or disk_readonly', 100) ORDER BY tags;

-- A filtering comparison keeps the left metric labels. Arithmetic and bool comparisons drop them.
SELECT tags, value FROM prometheusQuery('ts_metadata', 'writes_total > ignoring(device) disk_readonly', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata', 'writes_total / ignoring(device) disk_free_bytes', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata', 'writes_total > bool ignoring(device) group_left disk_readonly', 100);

-- Explicit on() can still match by type or unit.
SELECT count() FROM prometheusQuery('ts_metadata', 'disk_free_bytes and on(mountpoint, __unit__) disk_readonly', 100);
SELECT count() FROM prometheusQuery('ts_metadata', 'writes_total and on(mountpoint, __type__) disk_readonly', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata', 'disk_free_bytes / on(mountpoint, __unit__) disk_size_bytes', 100);

-- An aggregation can keep the unit even when it drops the metric name.
SELECT tags, value FROM prometheusQuery('ts_metadata', 'sum by (mountpoint, __unit__) (disk_free_bytes) > disk_readonly', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata',
    'sum by (mountpoint, __unit__) (disk_free_bytes) / max by (mountpoint, __unit__) (disk_free_bytes)', 100);
SELECT tags, value FROM prometheusQuery('ts_metadata',
    'sum without (device) (writes_total) / max without (device) (writes_total)', 100);

DROP TABLE ts_metadata;
