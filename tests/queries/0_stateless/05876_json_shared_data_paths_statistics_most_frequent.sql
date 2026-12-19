-- The statistics of the shared data keep the most frequent paths, not the first ones seen: 30 rare paths come before
-- 3 frequent ones, and the statistics have room for 10 paths, so a merge promotes the frequent paths.

DROP TABLE IF EXISTS test_wide;
DROP TABLE IF EXISTS test_compact;

CREATE TABLE test_wide (id UInt64, json JSON(max_dynamic_paths = 3)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, object_shared_data_max_paths_in_statistics = 10, merge_max_dynamic_subcolumns_in_wide_part = 0;

INSERT INTO test_wide SELECT number, if(number < 30, '{"r' || leftPad(toString(number), 2, '0') || '" : 1}', '{"f1" : 1, "f2" : 2, "f3" : 3}') FROM numbers(130) SETTINGS max_block_size = 1000, min_insert_block_size_rows = 1000;

-- All paths go to the shared data, whose statistics the merge recalculates.
OPTIMIZE TABLE test_wide FINAL;
SELECT 'wide', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_wide;

ALTER TABLE test_wide MODIFY SETTING merge_max_dynamic_subcolumns_in_wide_part = 3;
OPTIMIZE TABLE test_wide FINAL;
SELECT 'wide', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_wide;

CREATE TABLE test_compact (id UInt64, json JSON(max_dynamic_paths = 3)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, object_shared_data_max_paths_in_statistics = 10, merge_max_dynamic_subcolumns_in_compact_part = 0;

INSERT INTO test_compact SELECT number, if(number < 30, '{"r' || leftPad(toString(number), 2, '0') || '" : 1}', '{"f1" : 1, "f2" : 2, "f3" : 3}') FROM numbers(130) SETTINGS max_block_size = 1000, min_insert_block_size_rows = 1000;

-- Compact parts write the statistics taken from the sources.
OPTIMIZE TABLE test_compact FINAL;
SELECT 'compact', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_compact;

ALTER TABLE test_compact MODIFY SETTING merge_max_dynamic_subcolumns_in_compact_part = 3;
OPTIMIZE TABLE test_compact FINAL;
SELECT 'compact', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_compact;

-- The two tables below have many thousands of distinct paths. The `map` shared data serialization keeps writing them
-- fast, and the statistics do not depend on it.

-- With far more distinct paths than the counter holds, the paths seen once after it is full must not outrank a
-- frequent path.
DROP TABLE IF EXISTS test_overflow;
CREATE TABLE test_overflow (json JSON(max_dynamic_paths = 1)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, object_shared_data_max_paths_in_statistics = 1,
    object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_zero_level_parts = 'map';

INSERT INTO test_overflow SELECT if(number < 100, '{"hot" : 1}', '{"r' || toString(number) || '" : 1}') FROM numbers(10100)
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0, max_block_size = 20000, min_insert_block_size_rows = 20000;

OPTIMIZE TABLE test_overflow FINAL;
SELECT 'overflow', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_overflow;

-- A limit above the default applies to the statistics of inserted Compact parts: each part has 10001 distinct paths,
-- `z` occurs once in each of the three parts and every other path occurs twice in one part.
DROP TABLE IF EXISTS test_compact_limit;
CREATE TABLE test_compact_limit (json JSON(max_dynamic_paths = 1)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, object_shared_data_max_paths_in_statistics = 20000,
    object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_zero_level_parts = 'map';

INSERT INTO test_compact_limit SELECT if(number < 20000, '{"a' || leftPad(toString(intDiv(number, 2)), 5, '0') || '" : 1}', '{"z" : 1}') FROM numbers(20001)
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0, max_block_size = 65536, min_insert_block_size_rows = 65536;
INSERT INTO test_compact_limit SELECT if(number < 20000, '{"b' || leftPad(toString(intDiv(number, 2)), 5, '0') || '" : 1}', '{"z" : 1}') FROM numbers(20001)
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0, max_block_size = 65536, min_insert_block_size_rows = 65536;
INSERT INTO test_compact_limit SELECT if(number < 20000, '{"c' || leftPad(toString(intDiv(number, 2)), 5, '0') || '" : 1}', '{"z" : 1}') FROM numbers(20001)
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0, max_block_size = 65536, min_insert_block_size_rows = 65536;

OPTIMIZE TABLE test_compact_limit FINAL;
SELECT 'compact limit', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_compact_limit;

-- A query does not take the statistics of a Compact part, so `INSERT SELECT` builds them with the limit of the destination.
DROP TABLE IF EXISTS test_compact_src;
DROP TABLE IF EXISTS test_compact_dst;
CREATE TABLE test_compact_src (json JSON(max_dynamic_paths = 3)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, object_shared_data_max_paths_in_statistics = 1;
CREATE TABLE test_compact_dst (json JSON(max_dynamic_paths = 3)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, object_shared_data_max_paths_in_statistics = 3;

INSERT INTO test_compact_src SELECT '{"a" : 1, "b" : 2, "c" : 3}' SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0;
INSERT INTO test_compact_dst SELECT * FROM test_compact_src;
OPTIMIZE TABLE test_compact_dst FINAL;
SELECT 'compact insert select', arraySort(groupUniqArrayArray(JSONDynamicPaths(json))) FROM test_compact_dst;

DROP TABLE test_wide;
DROP TABLE test_compact;
DROP TABLE test_overflow;
DROP TABLE test_compact_limit;
DROP TABLE test_compact_src;
DROP TABLE test_compact_dst;
