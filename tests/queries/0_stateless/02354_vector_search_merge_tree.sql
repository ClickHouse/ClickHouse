-- Tests the declaration of VectorSearchMergeTree tables:
--     ENGINE = VectorSearchMergeTree(vec, cid, 'distance_function', dimensions, samples = 'samples_table', clustering = clustering_function(k[, ...])[, target_cluster_size = n])

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_copy;
DROP TABLE IF EXISTS samples;
DROP TABLE IF EXISTS samples_other_column;
DROP VIEW IF EXISTS samples_view;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number), toFloat32(number % 10)] FROM numbers(100);

SELECT 'Experimental setting';
SET allow_experimental_vector_search_merge_tree = 0;
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError SUPPORT_IS_DISABLED }
SET allow_experimental_vector_search_merge_tree = 1;

SELECT 'Engine syntax';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id) UNIQUE KEY id SETTINGS enable_unique_key = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'Invalid positional arguments';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree() ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance') ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree('vec', cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 1, 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'dotProduct', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 0, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 'two', samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }

SELECT 'Invalid named arguments';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples') ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), nprobe = 8) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = '', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 1, clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = 'hierarchicalKMeans') ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans()) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(0)) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(vec)) ORDER BY (cid, id); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 0) ORDER BY (cid, id); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 'large') ORDER BY (cid, id); -- { serverError INCORRECT_DATA }

SELECT 'Invalid columns';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(no_such_column, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, no_such_column, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(cid, vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(String)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, cid UInt32, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError ILLEGAL_COLUMN }


SELECT 'No CREATE OR REPLACE, REPLACE or CREATE ... AS SELECT';
CREATE OR REPLACE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id) AS SELECT 1, 1, [1., 2.]; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id);
REPLACE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'No CREATE TABLE ... AS or CLONE AS';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id);
CREATE TABLE tab_copy AS tab; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_copy CLONE AS tab; -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'Cluster id column must be in the primary key';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (intHash32(cid), id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY (tenant, cid, id);
DROP TABLE tab;
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) PRIMARY KEY tenant ORDER BY (tenant, cid, id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) PRIMARY KEY (tenant, cid) ORDER BY (tenant, cid, id);
DROP TABLE tab;

SELECT 'Samples table must exist';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'no_such_samples', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = no_such_database.samples, clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = samples, clustering = hierarchicalKMeans(4)) ORDER BY (cid, id);
DROP TABLE tab;

SELECT 'Samples table must have the vector column';
CREATE TABLE samples_other_column (embedding Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples_other_column', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError NO_SUCH_COLUMN_IN_TABLE }

SELECT 'Clustering function must accept the parameters and return the centroids';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = noSuchClusteringFunction(4)) ORDER BY (cid, id); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 1)) ORDER BY (cid, id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 16, 20, 100, 42, 1, 7)) ORDER BY (cid, id); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = uniqUpTo(4)) ORDER BY (cid, id); -- { serverError BAD_ARGUMENTS }

SELECT 'Samples table must have at least k rows';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(101, 16, 20, 1000)) ORDER BY (cid, id); -- { serverError BAD_ARGUMENTS }
CREATE VIEW samples_view AS SELECT vec FROM samples;
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples_view', clustering = hierarchicalKMeans(4)) ORDER BY (cid, id); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = VectorSearchMergeTree(vec, cid, 'cosineDistance', 2, samples = 'samples', clustering = hierarchicalKMeans(100, 16, 20, 1000, 42, 1)) ORDER BY (cid, id);
DROP TABLE tab;

SELECT 'Valid declaration';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(BFloat16)) ENGINE = VectorSearchMergeTree(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 1000) ORDER BY (cid, id) SETTINGS index_granularity = 8192;
SHOW CREATE TABLE tab;
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'tab';

SELECT 'Insert and merge';
INSERT INTO tab SELECT number, number % 7, [toBFloat16(number), 0] FROM numbers(10000);
INSERT INTO tab SELECT number, number % 11, [toBFloat16(number), 1] FROM numbers(10000);
OPTIMIZE TABLE tab FINAL;
SELECT count(), uniqExact(cid) FROM tab;
SELECT cid, count() FROM tab WHERE cid IN (3, 9) GROUP BY cid ORDER BY cid;

SELECT 'The vector and cluster id columns can not be dropped, renamed or changed to unsupported types';
ALTER TABLE tab DROP COLUMN vec; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
ALTER TABLE tab RENAME COLUMN vec TO vec2; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
ALTER TABLE tab MODIFY COLUMN vec Array(String); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE tab DROP COLUMN cid; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tab ADD COLUMN extra String;
SHOW CREATE TABLE tab;

SELECT 'Table stays usable after the samples table is dropped';
DROP VIEW samples_view;
DROP TABLE samples;
DETACH TABLE tab;
ATTACH TABLE tab;
ALTER TABLE tab MODIFY SETTING max_parts_to_merge_at_once = 10;
SELECT count() FROM tab;

SELECT 'Previously created tables are attached without the experimental setting';
SET allow_experimental_vector_search_merge_tree = 0;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT count() FROM tab;

DROP TABLE tab;
DROP TABLE samples_other_column;
