-- Tags: no-fasttest, replica, no-replicated-database
-- no-fasttest: the vector similarity index (USearch) is not built in the fast test.
-- no-replicated-database: the test counts the merges of exactly two replicas.

-- With `vector_similarity_index_deterministic_build`, two replicas which merge the same parts build byte-identical
-- vector similarity indexes. Without it, the index depends on the timing of the threads which build it and differs between
-- the replicas, so the replica which commits the merge second gets `CHECKSUM_DOESNT_MATCH` and fetches the part from the other one.

DROP TABLE IF EXISTS tab_r1 SYNC;
DROP TABLE IF EXISTS tab_r2 SYNC;

CREATE TABLE tab_r1 (id UInt64, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 16))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/tab', 'r1') ORDER BY id
SETTINGS vector_similarity_index_deterministic_build = 1;

CREATE TABLE tab_r2 (id UInt64, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 16))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/tab', 'r2') ORDER BY id
SETTINGS vector_similarity_index_deterministic_build = 1;

SET insert_keeper_fault_injection_probability = 0;

INSERT INTO tab_r1 SELECT number, arrayMap(i -> toFloat32(sin(number * 16 + i)), range(16)) FROM numbers(0, 2000);
INSERT INTO tab_r1 SELECT number, arrayMap(i -> toFloat32(sin(number * 16 + i)), range(16)) FROM numbers(2000, 2000);
INSERT INTO tab_r1 SELECT number, arrayMap(i -> toFloat32(sin(number * 16 + i)), range(16)) FROM numbers(4000, 2000);
SYSTEM SYNC REPLICA tab_r2;

-- Both replicas execute the merge themselves and compare the checksums of their merged part with the other replica.
OPTIMIZE TABLE tab_r1 FINAL SETTINGS alter_sync = 2;
SYSTEM SYNC REPLICA tab_r1;
SYSTEM SYNC REPLICA tab_r2;

SYSTEM FLUSH LOGS part_log;

SELECT 'Replicas which merged the parts themselves', uniqExact(table)
FROM system.part_log
WHERE database = currentDatabase() AND event_type = 'MergeParts' AND error = 0;

SELECT 'Merges with errors', count()
FROM system.part_log
WHERE database = currentDatabase() AND event_type = 'MergeParts' AND error != 0;

SELECT 'Rows', count() FROM tab_r2;

-- The index is used and returns the same neighbours on both replicas
SELECT id FROM tab_r1 ORDER BY L2Distance(vec, arrayMap(i -> toFloat32(sin(42 * 16 + i)), range(16))) LIMIT 1;
SELECT id FROM tab_r2 ORDER BY L2Distance(vec, arrayMap(i -> toFloat32(sin(42 * 16 + i)), range(16))) LIMIT 1;

DROP TABLE tab_r1 SYNC;
DROP TABLE tab_r2 SYNC;
