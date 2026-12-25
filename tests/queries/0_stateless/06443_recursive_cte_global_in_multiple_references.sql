-- Tags: shard

SET enable_analyzer = 1;
SET max_threads = 4;
SET prefer_localhost_replica = 0;

CREATE TABLE cte_numbers (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO cte_numbers SELECT number FROM numbers(20);
CREATE TABLE cte_dist AS cte_numbers ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), cte_numbers);

-- Concurrent copies of the recursive member can be on different iterations.
-- Each must see its own working table and its own `GLOBAL IN` result.
WITH RECURSIVE r AS
(
    SELECT toUInt64(0) AS i
    UNION ALL
    SELECT n + 1 FROM cte_dist WHERE n GLOBAL IN (SELECT i FROM r) AND n < 20
)
SELECT i, count() FROM
(
    SELECT i FROM r UNION ALL SELECT i FROM r UNION ALL SELECT i FROM r UNION ALL SELECT i FROM r
)
GROUP BY i ORDER BY i
SETTINGS max_recursive_cte_evaluation_depth = 40;

DROP TABLE cte_dist, cte_numbers;
