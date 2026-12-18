-- The partition key settings of a `TimeSeries` table are stored as strings, like `id_generator`.
-- `uuid_type_version` must be materialized into the types named in them at creation time, so the setting and an
-- equivalent explicit `PARTITION BY` clause of the inner engine give the same partition key.

SET enable_time_series_table = 1;
SET uuid_type_version = 2;

DROP TABLE IF EXISTS ts_setting;
DROP TABLE IF EXISTS ts_explicit;

CREATE TABLE ts_setting ENGINE = TimeSeries
SETTINGS samples_partition_by = 'CAST(tupleElement(id, 2), \'UUID\')';

CREATE TABLE ts_explicit ENGINE = TimeSeries
SAMPLES INNER ENGINE = AggregatingMergeTree
PARTITION BY CAST(tupleElement(id, 2), 'UUID');

SELECT t.name, i.partition_key
FROM system.tables AS t
INNER JOIN system.tables AS i
    ON i.name = '.inner_id.samples.' || toString(t.uuid)
WHERE t.database = currentDatabase()
    AND i.database = currentDatabase()
    AND t.name IN ('ts_setting', 'ts_explicit')
ORDER BY t.name;

SELECT extract(create_table_query, 'samples_partition_by = (\'(?:[^\'\\\\]|\\\\.)*\')') FROM system.tables WHERE database = currentDatabase() AND name = 'ts_setting' FORMAT TSVRaw;

-- The definition is stable when the table is reattached under another setting.
SET uuid_type_version = 1;
DETACH TABLE ts_setting;
ATTACH TABLE ts_setting;
SELECT extract(create_table_query, 'samples_partition_by = (\'(?:[^\'\\\\]|\\\\.)*\')') FROM system.tables WHERE database = currentDatabase() AND name = 'ts_setting' FORMAT TSVRaw;

DROP TABLE ts_setting;
DROP TABLE ts_explicit;
