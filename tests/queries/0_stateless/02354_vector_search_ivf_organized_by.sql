-- Tests the declaration of tables organized by IVF:
--     ORGANIZED BY IVF(vec, cid, 'distance_function', dimensions, samples = 'samples_table', clustering = clustering_function(k[, ...])[, target_cluster_size = n])

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_copy;
DROP TABLE IF EXISTS samples;
DROP TABLE IF EXISTS samples_other_column;
DROP VIEW IF EXISTS samples_view;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number), toFloat32(number % 10)] FROM numbers(100);

SELECT 'Experimental setting';
SET allow_experimental_ivf_organization = 0;
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError SUPPORT_IS_DISABLED }
SET allow_experimental_ivf_organization = 1;

SELECT 'Only IVF is supported';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY HNSW(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY cid; -- { serverError INCORRECT_QUERY }

SELECT 'Invalid positional arguments';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance'); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF('vec', cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 1, 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'dotProduct', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 0, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 'two', samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_DATA }

SELECT 'Invalid named arguments';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples'); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), nprobe = 8); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = '', clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 1, clustering = hierarchicalKMeans(4)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = 'hierarchicalKMeans'); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans()); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(0)); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(vec)); -- { serverError INCORRECT_QUERY }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 0); -- { serverError INCORRECT_DATA }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 'large'); -- { serverError INCORRECT_DATA }

SELECT 'Invalid columns';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(no_such_column, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, no_such_column, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(cid, vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(String)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError ILLEGAL_COLUMN }
CREATE TABLE tab (id UInt64, cid UInt32, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError ILLEGAL_COLUMN }

SELECT 'Only MergeTree-family engines';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = Memory ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/tab', 'r1') ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError NOT_IMPLEMENTED }

SELECT 'No CREATE OR REPLACE, REPLACE or CREATE ... AS SELECT';
CREATE OR REPLACE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) AS SELECT 1, 1, [1., 2.]; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id);
REPLACE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'No CREATE TABLE ... AS or CLONE AS';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4));
CREATE TABLE tab_copy AS tab; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_copy CLONE AS tab; -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT 'Cluster id column must be in the primary key';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (intHash32(cid), id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (tenant, cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4));
DROP TABLE tab;
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree PRIMARY KEY tenant ORDER BY (tenant, cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (tenant UInt32, id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree PRIMARY KEY (tenant, cid) ORDER BY (tenant, cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4));
DROP TABLE tab;

SELECT 'Samples table must exist';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'no_such_samples', clustering = hierarchicalKMeans(4)); -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = no_such_database.samples, clustering = hierarchicalKMeans(4)); -- { serverError UNKNOWN_TABLE }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = samples, clustering = hierarchicalKMeans(4));
DROP TABLE tab;

SELECT 'Samples table must have the vector column';
CREATE TABLE samples_other_column (embedding Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples_other_column', clustering = hierarchicalKMeans(4)); -- { serverError NO_SUCH_COLUMN_IN_TABLE }

SELECT 'Clustering function must accept the parameters and return the centroids';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = noSuchClusteringFunction(4)); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 1)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4, 16, 20, 100, 42, 1, 7)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = uniqUpTo(4)); -- { serverError BAD_ARGUMENTS }

SELECT 'Samples table must have at least k rows';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(101, 16, 20, 1000)); -- { serverError BAD_ARGUMENTS }
CREATE VIEW samples_view AS SELECT vec FROM samples;
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples_view', clustering = hierarchicalKMeans(4)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'cosineDistance', 2, samples = 'samples', clustering = hierarchicalKMeans(100, 16, 20, 1000, 42, 1));
DROP TABLE tab;

SELECT 'Valid declaration';
CREATE TABLE tab (id UInt64, cid UInt64, vec Array(BFloat16)) ENGINE = MergeTree ORDER BY (cid, id) ORGANIZED BY IVF(vec, cid, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4), target_cluster_size = 1000) SETTINGS index_granularity = 8192;
SHOW CREATE TABLE tab;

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
SET allow_experimental_ivf_organization = 0;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT count() FROM tab;

DROP TABLE tab;
DROP TABLE samples_other_column;
