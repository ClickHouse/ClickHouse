-- https://github.com/ClickHouse/ClickHouse/issues/148005
-- The merge on insert promotes shared data paths to dynamic paths, and there are more paths than the counter of the shared
-- data paths keeps.

SET optimize_on_insert = 1;

DROP TABLE IF EXISTS t;

-- Only a Compact part writes the statistics that the merge calculated.
CREATE TABLE t (json JSON(max_dynamic_paths = 10)) ENGINE = ReplacingMergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_small_parts = 'map';

-- Other paths take the place of the dynamic paths of the source.
INSERT INTO t SELECT toJSONString(CAST(arrayMap(x -> ('key' || toString(x), 0), range(61000)), 'Map(String, UInt32)'));
SELECT length(JSONAllPaths(json)), length(JSONDynamicPaths(json)) FROM t;

TRUNCATE TABLE t;

-- The source has no dynamic paths: the first 10 paths of the document are not in the sub-object.
INSERT INTO t SELECT j.^a FROM
(
    SELECT toJSONString(CAST(arrayMap(x -> (if(x < 10, 'b', 'a') || '.key' || toString(x), 0), range(61000)), 'Map(String, UInt32)'))::JSON(max_dynamic_paths = 10) AS j
);
SELECT length(JSONAllPaths(json)), length(JSONDynamicPaths(json)) FROM t;

DROP TABLE t;
