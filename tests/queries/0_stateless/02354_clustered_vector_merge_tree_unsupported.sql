-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests the operations which are not supported for ClusteredVectorMergeTree tables yet: BACKUP (the backup of a table would not
-- contain its centroids), UNDROP (the hidden objects are dropped with the table), DETACH TABLE and ATTACH TABLE (an attached table
-- would not get or check its hidden objects; tables are loaded by their database), the engine as the inner table of a materialized
-- view, moving or copying partitions between tables (the cluster ids of a table refer to its own centroids), and forms of CREATE
-- other than a plain CREATE TABLE on one server (ON CLUSTER, an explicit UUID, CREATE OR REPLACE TEMPORARY TABLE, a name with a dot). A materialized
-- view TO an existing ClusteredVectorMergeTree table works.

SET allow_experimental_clustered_vector_merge_tree = 1;
SET database_atomic_wait_for_drop_and_detach_synchronously = 0;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;

SELECT 'Forms of CREATE';
CREATE TABLE tab_on_cluster ON CLUSTER test_shard_localhost (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE tab_uuid UUID '7af01ec4-8735-49e1-84fa-90c328212642' (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
CREATE OR REPLACE TEMPORARY TABLE tab_temporary (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE `tab.dot` (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
INSERT INTO tab (id, vec) VALUES (0, [0, 0]);
SELECT count() FROM tab;

SELECT 'BACKUP';
BACKUP TABLE tab TO Disk('backups', {CLICKHOUSE_DATABASE:String}) FORMAT Null; -- { serverError NOT_IMPLEMENTED }

SELECT 'Materialized view';
CREATE TABLE source (id UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id
AS SELECT id, vec FROM source; -- { serverError NOT_IMPLEMENTED }
CREATE MATERIALIZED VIEW mv_to TO tab (id UInt64, vec Array(Float32)) AS SELECT id, vec FROM source;
INSERT INTO source VALUES (1, [1, 1]);
SELECT count() FROM tab;

SELECT 'Partitions between tables';
CREATE TABLE tab_other (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;
CREATE TABLE plain (id UInt64, vec Array(Float32), cid UInt64) ENGINE = MergeTree ORDER BY (cid, id);
ALTER TABLE tab_other ATTACH PARTITION tuple() FROM tab; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab_other REPLACE PARTITION tuple() FROM tab; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE tab MOVE PARTITION tuple() TO TABLE tab_other; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE plain ATTACH PARTITION tuple() FROM tab; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM tab_other;

SELECT 'RENAME DATABASE, DETACH TABLE and ATTACH TABLE';
-- The database loads its tables lazily, so a table may not be loaded yet when it is detached.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.samples VALUES ([0, 0]), ([100, 100]);
-- The samples table is not loaded yet when the table is created.
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;
RENAME DATABASE {CLICKHOUSE_DATABASE_1:Identifier} TO {CLICKHOUSE_DATABASE_2:Identifier} SETTINGS check_table_dependencies = 0; -- { serverError NOT_IMPLEMENTED }
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab; -- { serverError NOT_IMPLEMENTED }
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab; -- { serverError NOT_IMPLEMENTED }
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab2 (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError NOT_IMPLEMENTED }
-- An alias of the table is detached as usual.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.alias ENGINE = Alias('tab');
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.alias SYNC;
-- The tables of a database are loaded by the database, also without the samples table and the experimental setting.
DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.samples;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
SET allow_experimental_clustered_vector_merge_tree = 0;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.tab (id, vec) VALUES (1, [0, 0]);
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.tab;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab; -- { serverError NOT_IMPLEMENTED }
-- Also RENAME DATABASE and moving the table to another database, while the table is not loaded yet.
RENAME DATABASE {CLICKHOUSE_DATABASE_1:Identifier} TO {CLICKHOUSE_DATABASE_2:Identifier} SETTINGS check_table_dependencies = 0; -- { serverError NOT_IMPLEMENTED }
RENAME TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab TO {CLICKHOUSE_DATABASE:Identifier}.tab_moved SETTINGS check_table_dependencies = 0; -- { serverError NOT_IMPLEMENTED }
EXCHANGE TABLES {CLICKHOUSE_DATABASE:Identifier}.plain AND {CLICKHOUSE_DATABASE_1:Identifier}.tab; -- { serverError NOT_IMPLEMENTED }
SET allow_experimental_clustered_vector_merge_tree = 1;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT 'UNDROP';
DROP TABLE mv_to;
DROP TABLE tab;
UNDROP TABLE tab; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS mv_to;
DROP TABLE IF EXISTS tab_on_cluster;
DROP TABLE IF EXISTS tab_other;
DROP TABLE IF EXISTS tab_uuid;
DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS source;
DROP TABLE IF EXISTS plain;
DROP TABLE IF EXISTS samples;
