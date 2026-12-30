-- Tags: zookeeper, no-replicated-database
-- no-replicated-database: the test creates two replicas of a table and reads `system.mutations`

-- https://github.com/ClickHouse/ClickHouse/issues/148173
-- A mutation of a `ReplicatedMergeTree` table skips the partitions that its predicate rejects. The partition value does not
-- describe the rows whose values under NULL are lost.

CREATE TABLE t (n UInt64, k Nullable(UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', '1')
PARTITION BY assumeNotNull(k) ORDER BY n
SETTINGS allow_nullable_key = 1, skip_empty_columns_on_insert = 0,
    serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse', ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t SELECT number, nullIf(toUInt64(7), toUInt64(7)) FROM numbers(100);
INSERT INTO t SELECT number, 8 FROM numbers(100);

ALTER TABLE t DELETE WHERE assumeNotNull(k) = 0 SETTINGS mutations_sync = 2, optimize_mutations_with_partition_pruning = 1;
SELECT 'left', countIf(assumeNotNull(k) = 0), count() FROM t SETTINGS optimize_use_implicit_projections = 0;
-- The default does not match this predicate, so partition 7 is still skipped.
ALTER TABLE t DELETE WHERE assumeNotNull(k) = 8 SETTINGS mutations_sync = 2, optimize_mutations_with_partition_pruning = 1;
SELECT 'left', count() FROM t;
SELECT 'partitions', arraySort(block_numbers.partition_id) FROM system.mutations
WHERE database = currentDatabase() AND table = 't' ORDER BY mutation_id;
DROP TABLE t SYNC;

-- The replica that starts the mutation does not have the part with the NULL yet.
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
