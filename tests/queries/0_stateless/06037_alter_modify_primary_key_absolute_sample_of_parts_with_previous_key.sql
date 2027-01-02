-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- An absolute `SAMPLE N` is converted to a relative one by the number of rows that the query would read.
-- For a data part written before `MODIFY PRIMARY KEY`, this number is estimated with the primary index
-- of the previous primary key, the same as when the part is read.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_modify_key_absolute_sample;

CREATE TABLE t_modify_key_absolute_sample (a UInt64, h UInt64)
ENGINE = MergeTree ORDER BY (a, h) SAMPLE BY h
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_absolute_sample;

INSERT INTO t_modify_key_absolute_sample SELECT intDiv(number, 1000), intHash64(number) FROM numbers(1000000);

SELECT 'before';
SELECT count() FROM t_modify_key_absolute_sample SAMPLE 500 WHERE a = 7;

ALTER TABLE t_modify_key_absolute_sample MODIFY PRIMARY KEY h, MODIFY ORDER BY (h, a);

SELECT 'parts', count(), groupUniqArray(sorting_key_version) FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_absolute_sample' AND active;

-- The same relative sample size is derived, so the same rows are read.
SELECT 'after';
SELECT count() FROM t_modify_key_absolute_sample SAMPLE 500 WHERE a = 7;

DROP TABLE t_modify_key_absolute_sample;
