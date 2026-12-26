-- The `prometheus_remote_write_dynamic_routing_enabled` setting of the TimeSeries table engine exists from version 17
-- (see TimeSeriesVersion.h): a table of an earlier version must not have it, so that an older server can still attach the table.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_routing_16;
DROP TABLE IF EXISTS ts_routing_17;

CREATE TABLE ts_routing_16 ENGINE = TimeSeries SETTINGS version = 16, prometheus_remote_write_dynamic_routing_enabled = 1; -- { serverError INVALID_SETTING_VALUE }

CREATE TABLE ts_routing_16 ENGINE = TimeSeries SETTINGS version = 16;
ALTER TABLE ts_routing_16 MODIFY SETTING prometheus_remote_write_dynamic_routing_enabled = 1; -- { serverError INVALID_SETTING_VALUE }
SELECT position(create_table_query, 'prometheus_remote_write_dynamic_routing_enabled') > 0
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_routing_16';

CREATE TABLE ts_routing_17 ENGINE = TimeSeries SETTINGS version = 17;
ALTER TABLE ts_routing_17 MODIFY SETTING prometheus_remote_write_dynamic_routing_enabled = 1;
SELECT position(create_table_query, 'prometheus_remote_write_dynamic_routing_enabled = true') > 0
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_routing_17';

DROP TABLE ts_routing_16;
DROP TABLE ts_routing_17;
