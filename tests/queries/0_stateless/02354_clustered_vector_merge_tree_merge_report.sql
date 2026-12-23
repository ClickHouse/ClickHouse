-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests that merges of a ClusteredVectorMergeTree table with target_cluster_size report the clusters of the new part which exceed it
-- (see IVFMergeObserver), and change neither the rows nor the centroids. Tables without target_cluster_size report nothing.

SET allow_experimental_clustered_vector_merge_tree = 1;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);

CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2), target_cluster_size = 3)
ORDER BY id FORMAT Null;
CREATE TABLE tab_no_target (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;

-- 10 rows near [0, 0] and 2 near [100, 100], in two parts each.
INSERT INTO tab (id, vec) SELECT number, [toFloat32(number), 0] FROM numbers(5);
INSERT INTO tab (id, vec) SELECT number + 5, if(number < 5, [toFloat32(number), 0], [toFloat32(100), 100]) FROM numbers(7);
INSERT INTO tab_no_target SELECT * FROM tab;
INSERT INTO tab_no_target SELECT * FROM tab;

OPTIMIZE TABLE tab FINAL;
OPTIMIZE TABLE tab_no_target FINAL;

SELECT count(), uniqExact(cid) FROM tab;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;

SYSTEM FLUSH LOGS text_log;
SELECT extract(message, '\\d+ of \\d+ clusters exceed target_cluster_size = \\d+')
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND logger_name = 'IVFMergeObserver' AND message LIKE '%IVF table ' || currentDatabase() || '.tab (%';
SELECT count()
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND logger_name = 'IVFMergeObserver' AND message LIKE '%IVF table ' || currentDatabase() || '.tab\\_no\\_target %';

DROP TABLE IF EXISTS tab_no_target;
DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS samples;
