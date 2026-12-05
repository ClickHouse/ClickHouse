-- Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
-- The engine is supported in Atomic databases only.

-- Tests the hidden centroids table and dictionary created for a ClusteredVectorMergeTree table

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_renamed;
DROP TABLE IF EXISTS samples;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number), toFloat32(number % 10)] FROM numbers(100);

SET allow_experimental_clustered_vector_merge_tree = 1;

CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'cosineDistance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id FORMAT Null;

SELECT 'Hidden objects';
SELECT replaceOne(name, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'tab'), '<uuid>') AS name, engine, partition_key, sorting_key
FROM system.tables
WHERE database = currentDatabase() AND startsWith(name, '_ivf_')
ORDER BY name;

SELECT 'Centroids table';
SELECT name, type FROM system.columns
WHERE database = currentDatabase() AND startsWith(table, '_ivf_quantizer_')
ORDER BY position;

SELECT 'Centroids dictionary';
SELECT key.names, key.types, attribute.names, attribute.types FROM system.dictionaries
WHERE database = currentDatabase() AND startsWith(name, '_ivf_centroids_dict_');

SELECT 'Objects keep their names after RENAME';
RENAME TABLE tab TO tab_renamed;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_ivf_');

SELECT 'Objects are dropped with the table';
DROP TABLE tab_renamed;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_ivf_');

SELECT 'Other tables have no hidden objects';
CREATE TABLE tab (id UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_ivf_');
DROP TABLE tab;

DROP TABLE samples;
