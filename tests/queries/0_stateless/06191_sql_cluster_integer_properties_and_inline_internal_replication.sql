-- Tags: no-parallel
-- no-parallel: creates and drops a global SQL-managed cluster

-- Integer properties used to be truncated toward zero: `port = 65535.5` was stored as `65535`.
-- An inline shard ignored `internal_replication`, unlike the same shard written with one `REPLICA`.

DROP CLUSTER IF EXISTS test_sql_cluster_06191;

CREATE CLUSTER test_sql_cluster_06191 (SHARD (host = '127.0.0.1', port = 65535.5)); -- { serverError BAD_ARGUMENTS }
CREATE CLUSTER test_sql_cluster_06191 (SHARD (host = '127.0.0.1', port = 9000, weight = -0.5)); -- { serverError BAD_ARGUMENTS }
CREATE CLUSTER test_sql_cluster_06191 (SHARD (REPLICA (host = '127.0.0.1', port = 9000, priority = 1.5))); -- { serverError BAD_ARGUMENTS }

CREATE CLUSTER test_sql_cluster_06191 (
    SHARD (host = '127.0.0.1', port = 9000, internal_replication = 1),
    SHARD (host = '127.0.0.2', port = 9000, weight = 3),
    SHARD (internal_replication = 1, REPLICA (host = '127.0.0.3', port = 9000))
);

SELECT shard_num, shard_weight, internal_replication, replica_num, host_name, port
FROM system.clusters
WHERE cluster = 'test_sql_cluster_06191'
ORDER BY shard_num, replica_num;

DROP CLUSTER test_sql_cluster_06191;
