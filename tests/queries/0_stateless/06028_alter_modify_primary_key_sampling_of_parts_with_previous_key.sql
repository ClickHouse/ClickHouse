-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- A data part written before `MODIFY PRIMARY KEY` has the primary index for the previous primary key.
-- A query with `SAMPLE` narrows the range of the sampling key, and the primary index of such a part
-- is used for this range as well, if it has the sampling key.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_modify_key_sample;

CREATE TABLE t_modify_key_sample (h UInt64, a UInt64)
ENGINE = MergeTree ORDER BY (h, a) SAMPLE BY h
SETTINGS index_granularity = 1024, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_sample;

INSERT INTO t_modify_key_sample SELECT intHash64(number), number FROM numbers(1000000);

SELECT 'before';
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 SETTINGS max_rows_to_read = 20000;
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 OFFSET 0.5 SETTINGS max_rows_to_read = 20000;

ALTER TABLE t_modify_key_sample MODIFY PRIMARY KEY h;

SELECT 'parts', count(), groupUniqArray(sorting_key_version) FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_sample' AND active;

-- The same rows are read with the primary index of the part that has the previous primary key.
SELECT 'after';
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 SETTINGS max_rows_to_read = 20000;
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 OFFSET 0.5 SETTINGS max_rows_to_read = 20000;

-- With a part that has the new primary key too.
INSERT INTO t_modify_key_sample SELECT intHash64(number), number FROM numbers(1000000, 1000000);

SELECT 'parts', count(), arraySort(groupUniqArray(sorting_key_version)) FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_sample' AND active;

SELECT 'two parts';
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 SETTINGS max_rows_to_read = 40000;
SELECT count(), sum(a) FROM t_modify_key_sample SAMPLE 0.001 SETTINGS max_rows_to_read = 0, use_primary_key = 0;

DROP TABLE t_modify_key_sample;
