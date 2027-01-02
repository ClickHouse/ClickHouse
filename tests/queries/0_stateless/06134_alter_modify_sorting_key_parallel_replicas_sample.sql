-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- A read in order that is coordinated between parallel replicas sorts the rows of a part with a previous sorting key.
-- The filter of `SAMPLE` is applied after that sort, so the sort must not keep only the first rows for `LIMIT`.

SET allow_experimental_modify_sorting_key = 1;
-- The setting changes what `MODIFY ORDER BY` does to the key, and the old part has to keep the previous key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_pr_sample;

CREATE TABLE t_modify_key_pr_sample (a UInt64, b UInt64, h UInt64)
ENGINE = MergeTree ORDER BY (a, h) SAMPLE BY h
SETTINGS merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_pr_sample;

-- The three rows with the smallest values of the new key are not in the sample.
INSERT INTO t_modify_key_pr_sample VALUES
    (1, 1, 18446744073709551610),
    (2, 2, 18446744073709551610),
    (3, 3, 18446744073709551610),
    (4, 4, 1), (5, 5, 2), (6, 6, 3);

ALTER TABLE t_modify_key_pr_sample MODIFY PRIMARY KEY (b, h), MODIFY ORDER BY (b, h);

SET optimize_read_in_order = 1;

SELECT 'without parallel replicas';
SELECT b FROM t_modify_key_pr_sample SAMPLE 0.5 ORDER BY b LIMIT 3 SETTINGS enable_parallel_replicas = 0;

SELECT 'with parallel replicas';
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0;

SELECT b FROM t_modify_key_pr_sample SAMPLE 0.5 ORDER BY b LIMIT 3;
SELECT b FROM t_modify_key_pr_sample SAMPLE 0.5 ORDER BY b DESC LIMIT 3;

DROP TABLE t_modify_key_pr_sample;
