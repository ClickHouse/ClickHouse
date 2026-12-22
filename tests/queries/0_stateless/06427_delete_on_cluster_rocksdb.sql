-- Tags: distributed, no-replicated-database, no-fasttest, use-rocksdb
-- Tag no-replicated-database: ON CLUSTER is not allowed
-- Tag no-fasttest: In fasttest, ENABLE_LIBRARIES=0, so rocksdb engine is not enabled by default

SET distributed_ddl_output_mode = 'none';

DROP TABLE IF EXISTS rocksdb_delete_on_cluster;
CREATE TABLE rocksdb_delete_on_cluster (key UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO rocksdb_delete_on_cluster VALUES (1, 'one'), (2, 'two'), (3, 'three');

DELETE FROM rocksdb_delete_on_cluster ON CLUSTER nonexistent_cluster WHERE key = 1; -- { serverError CLUSTER_DOESNT_EXIST }
SELECT key FROM rocksdb_delete_on_cluster ORDER BY key;

DELETE FROM rocksdb_delete_on_cluster ON CLUSTER test_shard_localhost WHERE key = 1;
SELECT key FROM rocksdb_delete_on_cluster ORDER BY key;

DROP TABLE rocksdb_delete_on_cluster;
