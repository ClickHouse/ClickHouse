-- Tags: distributed

DROP TABLE IF EXISTS qbit_dist;
DROP TABLE IF EXISTS qbit_local;

CREATE TABLE qbit_local (id UInt32, v Nullable(QBit(Float32, 2))) ENGINE = ReplacingMergeTree ORDER BY id;
CREATE TABLE qbit_dist AS qbit_local ENGINE = Distributed(test_shard_localhost, currentDatabase(), qbit_local);
INSERT INTO qbit_local VALUES (1, [1, 0]), (2, NULL), (3, [0, 2]);

SET prefer_localhost_replica = 0;
SET optimize_qbit_distance_function_reads = 1;

-- The initiator must request the bit planes before forwarding the query to the shard.
SELECT countIf(explain LIKE '%column_name: v.%') FROM
    (EXPLAIN QUERY TREE SELECT L2DistanceTransposed(v, [0, 0], 4) FROM qbit_dist FINAL);
SELECT countIf(explain LIKE '%column_name: v.%') FROM
    (EXPLAIN QUERY TREE SELECT L2DistanceTransposed(v, [0, 0], 4) FROM qbit_dist FINAL SETTINGS optimize_qbit_distance_function_reads = 0);
-- At full precision and dimension, keep the original column.
SELECT countIf(explain LIKE '%column_name: v.%') FROM
    (EXPLAIN QUERY TREE SELECT L2DistanceTransposed(v, [0, 0], 32) FROM qbit_dist FINAL);
SELECT countIf(explain LIKE '%column_name: v.%') FROM
    (EXPLAIN QUERY TREE SELECT cosineDistanceTransposed(v, [1, 0], 8) FROM remote('127.0.0.1', currentDatabase(), qbit_local));
SELECT countIf(explain LIKE '%column_name: v.%') FROM
    (EXPLAIN QUERY TREE SELECT L2DistanceTransposed(v, [0, 0], 4) FROM cluster(test_shard_localhost, currentDatabase(), qbit_local));

-- Exercise the remote header and the null map with the distance in both the projection and sort key.
SELECT id, L2DistanceTransposed(v, [0, 0], 8) AS d FROM qbit_dist FINAL ORDER BY d NULLS LAST, id;
SELECT id, L2DistanceTransposed(v, [0, 0], 8) AS d FROM remote('127.0.0.1', currentDatabase(), qbit_local) FINAL ORDER BY d NULLS LAST, id;

DROP TABLE qbit_dist;
DROP TABLE qbit_local;
