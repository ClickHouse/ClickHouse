-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests that the IVF rewrite (reading only the nearest clusters) applies only to queries which return the first rows of the order:
-- queries whose result depends on other rows (a negative or fractional LIMIT or OFFSET, window functions, aggregation, DISTINCT,
-- LIMIT BY, WITH TIES, LIMIT ... UNTIL, WITH FILL) read all rows, and so do queries whose reference vector reads a column (e.g. of an outer query) or calls a
-- function whose result differs between queries (the nearest clusters are found by another query), or whose ORDER BY measures the
-- distance of a vector column of another table (e.g. of an outer query). Limits and filters on the result of the query
-- do not apply to the nearest clusters.

SET allow_experimental_clustered_vector_merge_tree = 1;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);

-- Two clusters: rows 0-5 near [0, 0], rows 6-9 near [100, 100].
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;
INSERT INTO tab (id, vec) SELECT number, if(number < 6, [toFloat32(number), 0], [toFloat32(100 + number), 100]) FROM numbers(10);

SET ivf_nprobe = 1;

SELECT 'Rewritten';
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 3);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 3 OFFSET 1);
SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 3);
-- A scalar subquery as the reference vector (EXPLAIN does not evaluate it, so only the results are checked).
SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(vec, (SELECT [0., 0.])) LIMIT 3);
SELECT arraySort(groupArray(id)) FROM (SELECT id FROM tab ORDER BY L2Distance(vec, (SELECT [0., 0.])) LIMIT 3 SETTINGS ivf_epsilon = 0.5);

SELECT 'Not rewritten';
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT -1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 0.5);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 3 OFFSET -1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1 WITH TIES);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 100 UNTIL id = 4);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) WITH FILL FROM 0 TO 5 STEP 1 LIMIT 3);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id, count() OVER () FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id, count() FROM tab GROUP BY id, vec ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT DISTINCT id, vec FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1 BY id LIMIT 3);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, arrayMap(x -> toFloat32(id), range(2))) LIMIT 1);
SELECT countIf(explain LIKE '%element set%') FROM (EXPLAIN indexes = 1 SELECT id FROM tab ORDER BY L2Distance(vec, if(queryID() = initialQueryID(), [0., 0.], [100., 100.])) LIMIT 1);

SELECT 'Results of queries which are not rewritten';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT -1;
SELECT id, count() OVER () FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1;
SELECT q.id, (SELECT id FROM tab ORDER BY L2Distance(vec, q.vec) LIMIT 1) FROM tab AS q WHERE q.id IN (0, 9) ORDER BY q.id;
-- With parallel replicas, queryID() differs from initialQueryID() on the replicas, which changes the query itself.
SELECT id FROM tab ORDER BY L2Distance(vec, if(queryID() = initialQueryID(), [0., 0.], [100., 100.])) LIMIT 1 SETTINGS enable_parallel_replicas = 0;

SELECT 'Result limits';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1 SETTINGS ivf_nprobe = 64, max_result_rows = 1;
-- The filter of the result applies to the result only, not to the query which finds the nearest clusters (which has neither the
-- column id nor the result's alias cid).
SELECT id FROM tab ORDER BY L2Distance(vec, [100., 100.]) LIMIT 1 SETTINGS ivf_nprobe = 2, additional_result_filter = 'id >= 6';
SELECT id AS cid FROM tab ORDER BY L2Distance(vec, [100., 100.]) LIMIT 1 SETTINGS ivf_nprobe = 2, additional_result_filter = 'cid < 10000000000000';

SELECT 'Distance of the vector of an outer query';
SELECT s.vec, (SELECT id FROM tab ORDER BY L2Distance(s.vec, [0., 0.]), id DESC LIMIT 1) FROM samples AS s ORDER BY s.vec;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS samples;
