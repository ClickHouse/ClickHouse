-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests that CREATE TABLE of a ClusteredVectorMergeTree table creates the table or leaves nothing behind: limits on the result of the
-- query (and the settings which reshape it, like filter) neither stop it before the table exists nor cut the training short, and when the hidden objects can not all be created (the limit on the number of tables
-- of the database), none of them is left.

SET allow_experimental_clustered_vector_merge_tree = 1;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);

SELECT 'Result limits';
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id
SETTINGS max_block_size = 1, max_result_rows = 1, max_result_bytes = 1, result_overflow_mode = 'break', limit = 1 FORMAT Null;
EXISTS TABLE tab;
INSERT INTO tab (id, vec) VALUES (1, [1, 1]);
SELECT count() FROM tab;

SELECT 'Query-construction settings';
CREATE TABLE tab_filter (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id
SETTINGS filter = '0', select = 'phase', order = 'phase', page = 1 FORMAT Null;
INSERT INTO tab_filter (id, vec) VALUES (1, [0, 0]), (2, [100, 100]);
SELECT id FROM tab_filter ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1 SETTINGS filter = 'id = 1';
SELECT id FROM tab_filter ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1 SETTINGS select = 'id', order = 'id';

SELECT 'Centroids which can not assign vectors';
CREATE TABLE samples_large (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_large VALUES ([1e19, 0]), ([0, 1e19]);
CREATE TABLE tab_large (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples_large', clustering = groupArray(2)) ORDER BY id FORMAT Null; -- { serverError INCORRECT_DATA }
EXISTS TABLE tab_large;

SELECT 'TRUNCATE ALL TABLES keeps the centroids, also of a detached table';
-- The centroids of tab and tab_filter, in their hidden centroids tables.
SELECT count() FROM merge(currentDatabase(), '^_ivf_quantizer_');
TRUNCATE ALL TABLES FROM {CLICKHOUSE_DATABASE:Identifier};
SELECT count() FROM merge(currentDatabase(), '^_ivf_quantizer_');
DETACH TABLE tab_filter;
TRUNCATE ALL TABLES FROM {CLICKHOUSE_DATABASE:Identifier};
ATTACH TABLE tab_filter;
SELECT count() FROM merge(currentDatabase(), '^_ivf_quantizer_');

SELECT 'Limit on the number of tables';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS max_tables = 2;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError TOO_MANY_TABLES }
SHOW TABLES FROM {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
