-- A subcolumn of a constant `ALIAS` column whose expression needs a cast to the column type,
-- read through query-based parallel replicas and through `remote`.

DROP TABLE IF EXISTS t_alias_subcolumn;

CREATE TABLE t_alias_subcolumn
(
    id UInt64,
    a Array(UInt64) ALIAS [1, 2, 3],
    t Tuple(x UInt64, y String) ALIAS (1, 'a')
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_alias_subcolumn (id) VALUES (1), (2);

SELECT id, a.size0, t.x, t.y FROM t_alias_subcolumn ORDER BY id;

SELECT id, a.size0, t.x, t.y FROM t_alias_subcolumn ORDER BY id
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0;

SELECT id, a.size0, t.x, t.y FROM remote('127.0.0.{1,2}', currentDatabase(), t_alias_subcolumn) ORDER BY id;

DROP TABLE t_alias_subcolumn;
