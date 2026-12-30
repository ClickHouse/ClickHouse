-- Tags: distributed

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE r (g UInt64, b UInt64) ENGINE = MergeTree ORDER BY g;

INSERT INTO l SELECT number FROM numbers(5);
INSERT INTO r SELECT number, number % 2 FROM numbers(5);

SELECT 'Local tables';
SELECT count() FROM l INNER JOIN r ON l.id = r.g PREWHERE r.b = 0;

SELECT 'Remote tables';
SELECT count()
FROM remote('127.0.0.1', currentDatabase(), 'l') AS l
INNER JOIN remote('127.0.0.1', currentDatabase(), 'r') AS r ON l.id = r.g
PREWHERE r.b = 0
SETTINGS prefer_localhost_replica = 1;

SELECT count()
FROM remote('127.0.0.1', currentDatabase(), 'l') AS l
INNER JOIN remote('127.0.0.1', currentDatabase(), 'r') AS r ON l.id = r.g
PREWHERE r.b = 0
SETTINGS prefer_localhost_replica = 0;

SELECT 'LEFT JOIN, the condition is applied before the join';
SELECT l.id, r.b
FROM remote('127.0.0.1', currentDatabase(), 'l') AS l
LEFT JOIN remote('127.0.0.1', currentDatabase(), 'r') AS r ON l.id = r.g
PREWHERE r.b = 0
ORDER BY l.id
SETTINGS join_use_nulls = 1;

SELECT 'Every step of a recursive CTE';
WITH RECURSIVE t AS
(
    SELECT toUInt64(0) AS n
    UNION ALL
    SELECT r.g + 1 FROM t INNER JOIN remote('127.0.0.1', currentDatabase(), 'r') AS r ON r.g = t.n PREWHERE r.b = 0
)
SELECT n FROM t ORDER BY n;

SELECT 'Parallel replicas';
SELECT a.id
FROM
(
    SELECT l.id AS id
    FROM l INNER JOIN remote('127.0.0.1', currentDatabase(), 'r') AS r ON l.id = r.g
    PREWHERE r.b = 0
) AS a
INNER JOIN (SELECT DISTINCT id FROM l) AS d ON a.id = d.id
ORDER BY a.id
SETTINGS enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

DROP TABLE l;
DROP TABLE r;
