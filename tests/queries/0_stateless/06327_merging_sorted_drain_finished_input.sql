-- Tags: shard
-- Random settings limits: prefer_localhost_replica=(1, 1)

-- With `exact_rows_before_limit`, a merge that reaches its limit keeps draining its inputs.
-- An input whose last chunk arrives together with its finish must not stall the drain (Pipeline stuck).

DROP TABLE IF EXISTS t_drain_dist;
DROP TABLE IF EXISTS t_drain_local;

CREATE TABLE t_drain_local (id Int32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_drain_local SELECT number FROM numbers(1000);
CREATE TABLE t_drain_dist (id Int32) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_drain_local, id);

SELECT DISTINCT id FROM remote('127.0.0.{1,2}', currentDatabase(), t_drain_dist) ORDER BY id LIMIT 1
SETTINGS exact_rows_before_limit = 1, distributed_group_by_no_merge = 2, max_block_size = 100, max_threads = 4;

DROP TABLE t_drain_dist;
DROP TABLE t_drain_local;
