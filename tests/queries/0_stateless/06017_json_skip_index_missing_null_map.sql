-- A `JSONAllPaths` index must not skip granules without the path when the filter matches the null map of a type hint:
-- it reads 1 there, not the default of `UInt8`.

DROP TABLE IF EXISTS t_json_bf_null_map;
DROP TABLE IF EXISTS t_json_tokenbf_null_map;

CREATE TABLE t_json_bf_null_map (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_bf_null_map VALUES (1, '{}'), (2, '{"x":[1]}'), (3, '{"y":"z"}'), (4, '{"x":5}');

CREATE TABLE t_json_tokenbf_null_map (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE tokenbf_v1(1024, 3, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_tokenbf_null_map VALUES (1, '{}'), (2, '{"x":[1]}'), (3, '{"y":"z"}'), (4, '{"x":5}');

SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Int64`.null = 1;
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Int64`.null IN (1, 2);
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE CAST(data.x.:`Int64`.null, 'String') = '1';
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE CAST(data.x.:`Int64`.null, 'String') IN ('1', '2');
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf_null_map WHERE CAST(data.x.:`Int64`.null, 'String') = '1';

SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Variant(Int64, String)`.Int64.null = 1;
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE CAST(data.x.:`Variant(Int64, String)`.Int64.null, 'String') IN ('1', '2');

-- A missing path does not match 0, so the index is used.
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Int64`.null = 0 SETTINGS force_data_skipping_indices = 'idx';

-- The null map of array elements reads [], and the value itself reads NULL.
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Array(Nullable(Int64))`.null = [];
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Array(Nullable(Int64))`.null = [0] SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_bf_null_map WHERE data.x.:`Int64` = 5 SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE t_json_bf_null_map;
DROP TABLE t_json_tokenbf_null_map;
