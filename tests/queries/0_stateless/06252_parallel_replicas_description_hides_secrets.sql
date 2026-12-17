-- Tags: no-fasttest
-- Tag no-fasttest: Depends on OpenSSL

-- The description of the `ReadFromRemoteParallelReplicas` step contains the query sent to the replicas.
-- A secret which appears in this query only after a view is inlined must be hidden in `EXPLAIN`.

DROP VIEW IF EXISTS v_secret;
DROP TABLE IF EXISTS t_secret;

CREATE TABLE t_secret (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_secret VALUES ('a'), ('b');
CREATE VIEW v_secret AS SELECT s, hex(encrypt('aes-128-ecb', s, 'viewsecretkey123')) AS e FROM t_secret;

SET enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0;

-- The query still returns the right result: the replicas receive the key.
SELECT e = hex(encrypt('aes-128-ecb', s, 'viewsecretkey123')) FROM v_secret ORDER BY s;

SELECT countIf(explain LIKE '%ReadFromRemoteParallelReplicas%'), countIf(explain LIKE '%viewsecretkey123%')
FROM (EXPLAIN description = 1 SELECT e FROM v_secret ORDER BY s);

DROP VIEW v_secret;
DROP TABLE t_secret;
