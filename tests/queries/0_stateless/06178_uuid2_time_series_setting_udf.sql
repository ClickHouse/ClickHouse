-- Tags: no-parallel
-- Tag no-parallel: creates a SQL user-defined function, which is global.

-- A SQL user-defined function in a partition expression given by a setting of `TimeSeries` gets the same
-- `uuid_type_version` semantics as in an explicit `PARTITION BY` clause.

SET enable_time_series_table = 1;

DROP FUNCTION IF EXISTS uuid2_06178_part;
SET uuid_type_version = 1;
CREATE FUNCTION uuid2_06178_part AS x -> CAST(tupleElement(x, 2), 'UUID');

SET uuid_type_version = 2;
CREATE TABLE ts_setting ENGINE = TimeSeries SETTINGS samples_partition_by = 'uuid2_06178_part(id)';
CREATE TABLE ts_explicit ENGINE = TimeSeries SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY uuid2_06178_part(id);

SELECT partition_key FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner_id.samples.%';

DROP TABLE ts_setting;
DROP TABLE ts_explicit;
DROP FUNCTION uuid2_06178_part;
