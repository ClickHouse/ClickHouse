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

DROP TABLE test_wide;
DROP TABLE test_compact;
