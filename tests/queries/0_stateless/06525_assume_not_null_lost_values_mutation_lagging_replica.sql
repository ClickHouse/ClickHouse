-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database: the test creates two replicas of a table
-- no-shared-merge-tree: the test stops the part fetches between `ReplicatedMergeTree` replicas

-- https://github.com/ClickHouse/ClickHouse/issues/148173
-- The same as 06525_assume_not_null_lost_values_mutation, but the replica that starts the mutation does not have the part with the
-- NULL yet.

CREATE TABLE r1 (n UInt64, k Nullable(UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/r', '1')
PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
CREATE TABLE r2 (n UInt64, k Nullable(UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/r', '2')
PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;

INSERT INTO r1 VALUES (1, 7);
SYSTEM SYNC REPLICA r2;
SYSTEM STOP FETCHES r1;
INSERT INTO r2 SELECT 2, nullIf(toUInt64(7), toUInt64(7));
SELECT 'before', (SELECT count() FROM r1), (SELECT count() FROM r2);

ALTER TABLE r1 DELETE WHERE assumeNotNull(k) = 0 SETTINGS mutations_sync = 0, optimize_mutations_with_partition_pruning = 1;
SYSTEM START FETCHES r1;
-- Waits for the previous mutation too.
ALTER TABLE r1 DELETE WHERE n = 100 SETTINGS mutations_sync = 2;
SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;
SELECT 'r1', n, k FROM r1 ORDER BY n;
SELECT 'r2', n, k FROM r2 ORDER BY n;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
