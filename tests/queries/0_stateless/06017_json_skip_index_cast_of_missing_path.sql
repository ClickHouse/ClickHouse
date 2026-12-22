-- A `JSONAllPaths` index must not prune granules lacking a path when the cast of what a missing path reads
-- matches: `CAST(json.x.:`Array(Int64)`, 'String')` reads '[]' there, not the empty string.

DROP TABLE IF EXISTS t_json_bf_cast;
DROP TABLE IF EXISTS t_json_tokenbf_cast;
DROP TABLE IF EXISTS t_json_typed_cast;

CREATE TABLE t_json_bf_cast (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_bf_cast VALUES (1, '{}'), (2, '{"x":[1]}'), (3, '{"y":"z"}');

CREATE TABLE t_json_tokenbf_cast (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE tokenbf_v1(1024, 3, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_tokenbf_cast VALUES (1, '{}'), (2, '{"x":[1]}'), (3, '{"y":"z"}');

SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Int64)`, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'Nullable(String)') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') IN ('[]', 'z');
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE isNotNull(CAST(data.x.:`Array(Nullable(Int64))`, 'Nullable(String)'));

SELECT arraySort(groupArray(id)) FROM t_json_tokenbf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf_cast WHERE isNotNull(CAST(data.x.:`Array(Nullable(Int64))`, 'Nullable(String)'));

-- The null map of an absent type reads 1, not the default of its UInt8 type.
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE data.x.:`Int64`.null = 1;
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Int64`.null, 'String') = '1';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Int64`.null, 'String') IN ('1', '2');
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf_cast WHERE CAST(data.x.:`Int64`.null, 'String') = '1';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE data.x.:`Array(Nullable(Int64))`.null = [];
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`.null, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE data.x.:`Array(Nullable(Int64))`.null IN ([], [1]);
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Variant(Int64, String)`.Int64.null, 'String') IN ('1', '2');

-- A value other than what a missing path reads keeps the index usable.
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') = '[1]' SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_bf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') IN ('[1]', 'z') SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf_cast WHERE CAST(data.x.:`Array(Nullable(Int64))`, 'String') = '[1]' SETTINGS force_data_skipping_indices = 'idx';

-- The cast of a typed path's default throws here, which must not fail the query.
CREATE TABLE t_json_typed_cast (id UInt64, data JSON(s String), INDEX idx JSONAllPaths(data) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_typed_cast VALUES (1, '{"s":"5"}'), (2, '{"s":"6"}');

SELECT arraySort(groupArray(id)) FROM t_json_typed_cast WHERE CAST(data.s, 'UInt32') = 5;

DROP TABLE t_json_bf_cast;
DROP TABLE t_json_tokenbf_cast;
DROP TABLE t_json_typed_cast;
