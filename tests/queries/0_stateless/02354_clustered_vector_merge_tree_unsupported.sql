-- Tests the operations which are not supported for ClusteredVectorMergeTree tables yet: BACKUP (the backup of a table would not
-- contain its centroids), UNDROP (the hidden objects are dropped with the table) and the engine as the inner table of a materialized
-- view. A materialized view TO an existing ClusteredVectorMergeTree table works.

SET allow_experimental_clustered_vector_merge_tree = 1;
SET database_atomic_wait_for_drop_and_detach_synchronously = 0;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;

SELECT 'BACKUP';
BACKUP TABLE tab TO Disk('backups', '02354_clustered_vector_merge_tree_unsupported') FORMAT Null; -- { serverError NOT_IMPLEMENTED }

SELECT 'Materialized view';
CREATE TABLE source (id UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id
AS SELECT id, vec FROM source; -- { serverError NOT_IMPLEMENTED }
CREATE MATERIALIZED VIEW mv_to TO tab (id UInt64, vec Array(Float32)) AS SELECT id, vec FROM source;
INSERT INTO source VALUES (1, [1, 1]);
SELECT id FROM tab;

SELECT 'UNDROP';
DROP TABLE mv_to;
DROP TABLE tab;
UNDROP TABLE tab; -- { serverError NOT_IMPLEMENTED }
