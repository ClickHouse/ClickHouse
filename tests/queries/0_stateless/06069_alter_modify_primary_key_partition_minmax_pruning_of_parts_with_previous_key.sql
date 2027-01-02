-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- A data part written with a previous primary key is analyzed with that key, and the bounds of the partition minmax index
-- narrow its columns there as well (`use_partition_minmax_for_primary_key_pruning`): the change of the key must not make
-- the pruning of such a part looser.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_modify_pk_minmax;

CREATE TABLE t_modify_pk_minmax (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_pk_minmax SELECT number % 100, number % 10 FROM numbers(100);

SELECT 'with the key of the table';
SELECT trimLeft(explain) FROM
(
    EXPLAIN indexes = 1 SELECT count() FROM t_modify_pk_minmax WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)
    SETTINGS use_partition_minmax_for_primary_key_pruning = 1
)
WHERE explain LIKE '%Granules: %/%' AND explain NOT LIKE '%100/100%';

ALTER TABLE t_modify_pk_minmax MODIFY PRIMARY KEY id;
SELECT sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_pk_minmax' AND active;

SELECT 'with the previous key, use_partition_minmax_for_primary_key_pruning = 1';
SELECT trimLeft(explain) FROM
(
    EXPLAIN indexes = 1 SELECT count() FROM t_modify_pk_minmax WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)
    SETTINGS use_partition_minmax_for_primary_key_pruning = 1
)
WHERE explain LIKE '%Granules: %/%' AND explain NOT LIKE '%100/100%';

SELECT 'with the previous key, use_partition_minmax_for_primary_key_pruning = 0';
SELECT trimLeft(explain) FROM
(
    EXPLAIN indexes = 1 SELECT count() FROM t_modify_pk_minmax WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)
    SETTINGS use_partition_minmax_for_primary_key_pruning = 0
)
WHERE explain LIKE '%Granules: %/%' AND explain NOT LIKE '%100/100%';

SELECT count() FROM t_modify_pk_minmax WHERE (id = 0 AND event_time = 10) OR (id = 5 AND event_time > 1000)
SETTINGS use_partition_minmax_for_primary_key_pruning = 1;

DROP TABLE t_modify_pk_minmax;
