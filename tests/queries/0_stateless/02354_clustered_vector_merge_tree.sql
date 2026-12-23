-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests the declaration of ClusteredVectorMergeTree tables:
--     ENGINE = ClusteredVectorMergeTree(vec, 'distance_function', dimensions, samples = 'samples_table', clustering = clustering_function(k[, ...])[, target_cluster_size = n])

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_copy;
DROP TABLE IF EXISTS samples;
DROP TABLE IF EXISTS samples_other_column;
DROP VIEW IF EXISTS samples_view;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number + 1), toFloat32(number % 10)] FROM numbers(100); -- no zero vector, which cosineDistance training rejects

SELECT 'Experimental setting';
SET allow_experimental_clustered_vector_merge_tree = 0;
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError SUPPORT_IS_DISABLED }
SET allow_experimental_clustered_vector_merge_tree = 1;

SELECT 'Engine syntax';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ReplicatedClusteredVectorMergeTree('/clickhouse/tables/{database}/tab', 'r1', vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError UNKNOWN_STORAGE }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id UNIQUE KEY id SETTINGS enable_unique_key = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'Invalid positional arguments';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree() ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance') ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree('vec', 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), cluster_id_column = 'vec') ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), cluster_id_column = 1) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 1, 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'dotProduct', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 0, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 'two', samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_DATA }

SELECT 'Invalid named arguments';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples') ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), nprobe = 8) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = '', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 1, clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = 'hierarchicalKMeans') ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans()) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(0)) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(vec)) ORDER BY id; -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 0) ORDER BY id; -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 'large') ORDER BY id; -- { serverError INCORRECT_DATA }

SELECT 'Invalid columns';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(no_such_column, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(id, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, vec Array(String)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, vec Array(Float32), CONSTRAINT _ivf_dimensions CHECK length(vec) = 2) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError BAD_ARGUMENTS }

SELECT 'Only Atomic databases';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};


SELECT 'No CREATE OR REPLACE, REPLACE or CREATE ... AS SELECT';
CREATE OR REPLACE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id AS SELECT 1, [1., 2.]; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id;
REPLACE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'No CREATE TABLE ... AS or CLONE AS';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id FORMAT Null;
CREATE TABLE tab_copy AS tab; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_copy CLONE AS tab; -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'The engine adds the cluster id column and puts it first in the keys';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (intHash32(cid), id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (tenant UInt32, id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) PRIMARY KEY (tenant, cid) ORDER BY (tenant, id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cluster UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), cluster_id_column = 'cluster') ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) FORMAT Null;
SELECT name, type, default_kind, match(default_expression, '^__ivfAssign\\(vec, \'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\'\\)$'), is_in_sorting_key, is_in_primary_key FROM system.columns WHERE database = currentDatabase() AND table = 'tab' ORDER BY position;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 'tab';
DROP TABLE tab;
CREATE TABLE tab (tenant UInt32, id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) PRIMARY KEY tenant ORDER BY (tenant, id) FORMAT Null;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 'tab';
DROP TABLE tab;
CREATE TABLE tab (id UInt64, cid String, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), cluster_id_column = cluster) ORDER BY (cid, id) FORMAT Null;
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'tab';
DROP TABLE tab;

SELECT 'A descending sorting key';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id DESC FORMAT Null;
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'tab';
INSERT INTO tab (id, vec) VALUES (1, [1, 1]), (2, [2, 2]);
SELECT id FROM tab ORDER BY L2Distance(vec, [1., 1.]) LIMIT 1;
DROP TABLE tab;

SELECT 'Samples table must exist';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'no_such_samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = no_such_database.samples, clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = samples, clustering = hierarchicalKMeans(4)) ORDER BY id FORMAT Null;
DROP TABLE tab;

SELECT 'Samples table must have the vector column';
CREATE TABLE samples_other_column (embedding Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples_other_column', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NO_SUCH_COLUMN_IN_TABLE }

SELECT 'Clustering function must accept the parameters and return the centroids';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = noSuchClusteringFunction(4)) ORDER BY id; -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 1)) ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 16, 20, 100, 42, 1, 'f32', 7)) ORDER BY id; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = uniqUpTo(4)) ORDER BY id; -- { serverError BAD_ARGUMENTS }

SELECT 'Samples table must have at least k rows';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(101, 16, 20, 1000)) ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE VIEW samples_view AS SELECT vec FROM samples;
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples_view', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = ClusteredVectorMergeTree(vec, 'cosineDistance', 2, samples = 'samples', clustering = hierarchicalKMeans(100, 16, 20, 1000, 42, 1)) ORDER BY id FORMAT Null;
DROP TABLE tab;

SELECT 'Valid declaration';
CREATE TABLE tab (id UInt64, vec Array(BFloat16)) ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 1000) ORDER BY id SETTINGS index_granularity = 8192 FORMAT Null;
SELECT replaceRegexpAll(replaceRegexpAll(create_table_query, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<uuid>'), ' SETTINGS .*$', '') FROM system.tables WHERE database = currentDatabase() AND name = 'tab';
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'tab';

SELECT 'Insert and merge';
INSERT INTO tab (id, vec, cid) VALUES (1, [1, 2], 1); -- { serverError ILLEGAL_COLUMN }
INSERT INTO tab (id, vec, cid) SELECT number, [toBFloat16(number), 0], number % 7 FROM numbers(10000) SETTINGS insert_allow_materialized_columns = 1;
INSERT INTO tab (id, vec, cid) SELECT number, [toBFloat16(number), 1], number % 11 FROM numbers(10000) SETTINGS insert_allow_materialized_columns = 1;
INSERT INTO tab (id, vec) VALUES (1, [1, 2, 3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH, VIOLATED_CONSTRAINT }
INSERT INTO tab (id, vec, cid) SETTINGS insert_allow_materialized_columns = 1 VALUES (1, [1, 2, 3], 1); -- { serverError VIOLATED_CONSTRAINT }
OPTIMIZE TABLE tab FINAL;
SELECT count(), uniqExact(cid) FROM tab;
SELECT cid, count() FROM tab WHERE cid IN (3, 9) GROUP BY cid ORDER BY cid;
SELECT * FROM tab ORDER BY id, vec LIMIT 1;

SELECT 'The vector and cluster id columns can not be dropped, renamed or change their type';
ALTER TABLE tab DROP COLUMN vec; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE tab RENAME COLUMN vec TO vec2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY COLUMN vec Array(Float32); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab DROP COLUMN cid; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tab ADD COLUMN extra String;
SELECT replaceRegexpAll(replaceRegexpAll(create_table_query, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<uuid>'), ' SETTINGS .*$', '') FROM system.tables WHERE database = currentDatabase() AND name = 'tab';

SELECT 'Table stays usable after the samples table is dropped';
DROP VIEW samples_view;
DROP TABLE samples;
ALTER TABLE tab MODIFY SETTING max_parts_to_merge_at_once = 10;
SELECT count() FROM tab;

SELECT 'The cluster id column keeps its expression';
ALTER TABLE tab MODIFY COLUMN cid MATERIALIZED toUInt64(0); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY COLUMN cid DEFAULT __ivfAssign(vec, 'tab'); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY COLUMN cid MATERIALIZED __ivfAssign(vec, 'tab');
SELECT count() FROM tab;

SELECT 'The vector column is not rewritten without its cluster id';
ALTER TABLE tab MODIFY COLUMN vec Array(BFloat16) MATERIALIZED [100, 100]; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY COLUMN vec Array(BFloat16) DEFAULT [100, 100]; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY COLUMN vec Array(BFloat16) TTL toDateTime(id) + INTERVAL 1 DAY; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY TTL toDateTime(id) + INTERVAL 1 DAY GROUP BY cid SET vec = any(vec); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab CLEAR COLUMN vec; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab CLEAR COLUMN vec IN PARTITION tuple(); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab DROP CONSTRAINT _ivf_dimensions; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_vec_default (id UInt64, vec Array(Float32) MATERIALIZED [0, 0])
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_vec_ttl (id UInt64, vec Array(Float32) TTL toDateTime(id) + INTERVAL 1 DAY)
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MODIFY TTL toDateTime(id) + INTERVAL 100 YEAR;
SELECT count() FROM tab;

DROP TABLE tab;
DROP TABLE samples_other_column;

DROP TABLE IF EXISTS samples_view;
DROP TABLE IF EXISTS tab_copy;
DROP TABLE IF EXISTS tab_vec_default;
DROP TABLE IF EXISTS tab_vec_ttl;
DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS samples_other_column;
DROP TABLE IF EXISTS samples;
