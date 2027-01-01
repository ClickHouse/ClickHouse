-- Tags: zookeeper, no-replicated-database
-- no-replicated-database: the table has an explicit replica name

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
