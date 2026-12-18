-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- With FINAL, the parts with a previous primary key are filtered by the longest prefix of that key that is inside
-- the current sorting key: excluding rows by a condition on such columns does not change which row FINAL chooses.
-- So a condition on that prefix uses the primary index of the old parts and satisfies `force_primary_key`,
-- and a condition on a column of the previous key outside the current sorting key does not.

SET allow_experimental_modify_sorting_key = 1;
-- The test is about the primary index of the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_final_prefix;

CREATE TABLE t_modify_key_final_prefix (a UInt64, b UInt64, v UInt64)
ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;
SYSTEM STOP MERGES t_modify_key_final_prefix;

INSERT INTO t_modify_key_final_prefix SELECT number % 5, number, number FROM numbers(20);

ALTER TABLE t_modify_key_final_prefix MODIFY ORDER BY a;

SELECT count() FROM t_modify_key_final_prefix WHERE a = 1 SETTINGS force_primary_key = 1;
SELECT a, b, v FROM t_modify_key_final_prefix FINAL WHERE a = 1 SETTINGS force_primary_key = 1;
SELECT a, b, v FROM t_modify_key_final_prefix FINAL WHERE a = 1 SETTINGS force_primary_key = 0;
SELECT a, b, v FROM t_modify_key_final_prefix FINAL WHERE b = 6 SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT a, b, v FROM t_modify_key_final_prefix FINAL WHERE b = 16 SETTINGS force_primary_key = 0;

DROP TABLE t_modify_key_final_prefix;
