-- Every NULL of a Nullable sorting key column is one key for FINAL, but assumeNotNull returns the value
-- stored under each NULL, so a condition with it must not drop rows before the FINAL merge
SET explain_query_plan_default = 'legacy', enable_parallel_replicas = 0;
SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, apply_prewhere_after_final = 0;
SET apply_row_policy_after_final = 1, query_plan_optimize_lazy_final = 0;
SET use_skip_indexes = 1, use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1, use_skip_indexes_on_data_read = 0;
SET use_partition_pruning = 1, defer_partition_pruning_after_final = 1;
SET do_not_merge_across_partitions_select_final = 0, enable_automatic_decision_for_merging_across_partitions_for_final = 1;

-- nullable_serialization_version = 'basic': a sparse Nullable column does not keep the value stored under a NULL
DROP TABLE IF EXISTS t_final_nullable_key;
CREATE TABLE t_final_nullable_key (n UInt64, k Nullable(UInt64), ver UInt64)
ENGINE = ReplacingMergeTree(ver) ORDER BY (n, k)
SETTINGS allow_nullable_key = 1, index_granularity = 100, index_granularity_bytes = '10Mi', nullable_serialization_version = 'basic';
SYSTEM STOP MERGES t_final_nullable_key;
INSERT INTO t_final_nullable_key SELECT number, nullIf(toUInt64(1), toUInt64(1)), 1 FROM numbers(1000);
INSERT INTO t_final_nullable_key SELECT number, nullIf(toUInt64(2), toUInt64(2)), 2 FROM numbers(1000);

SELECT 'stored', arraySort(groupArray(assumeNotNull(k))) FROM t_final_nullable_key WHERE n = 0;
SELECT 'final', groupArray(ver) FROM t_final_nullable_key FINAL WHERE n = 0;
SELECT 'prewhere', groupArray(ver) FROM t_final_nullable_key FINAL WHERE n = 0 AND assumeNotNull(k) = 1;
SELECT 'lambda', groupArray(ver) FROM t_final_nullable_key FINAL WHERE n = 0 AND has(arrayMap(x -> assumeNotNull(x), [k]), 1);
SELECT 'prewhere kept', count() > 0 FROM (EXPLAIN actions = 1 SELECT ver FROM t_final_nullable_key FINAL WHERE n = 0 AND k = 1)
WHERE explain ILIKE '%Prewhere filter column%k%';

CREATE ROW POLICY p_final_nullable_key ON t_final_nullable_key USING assumeNotNull(k) = 1 TO ALL;
SELECT 'row policy', groupArray(ver) FROM t_final_nullable_key FINAL WHERE n = 0;
DROP ROW POLICY p_final_nullable_key ON t_final_nullable_key;
DROP TABLE t_final_nullable_key;

DROP TABLE IF EXISTS t_final_nullable_key_index;
CREATE TABLE t_final_nullable_key_index (n UInt64, k Nullable(UInt64), ver UInt64, INDEX ik k TYPE set(0) GRANULARITY 1)
ENGINE = ReplacingMergeTree(ver) ORDER BY (n, k)
SETTINGS allow_nullable_key = 1, index_granularity = 100, index_granularity_bytes = '10Mi', nullable_serialization_version = 'basic';
SYSTEM STOP MERGES t_final_nullable_key_index;
INSERT INTO t_final_nullable_key_index SELECT number, nullIf(toUInt64(1), toUInt64(1)), 1 FROM numbers(1000);
INSERT INTO t_final_nullable_key_index SELECT number, nullIf(toUInt64(2), toUInt64(2)), 2 FROM numbers(1000);
SELECT 'skip index', groupArray(ver) FROM t_final_nullable_key_index FINAL WHERE n = 0 AND assumeNotNull(k) = 1
SETTINGS optimize_move_to_prewhere = 0;
-- the constraint optimization adds indexHint(assumeNotNull(k) = 1), which only the indexes read
ALTER TABLE t_final_nullable_key_index ADD CONSTRAINT c CHECK assumeNotNull(k) = ver;
SELECT 'skip index hint', groupArray(ver) FROM t_final_nullable_key_index FINAL WHERE n = 0 AND ver = 1
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1, optimize_append_index = 1;
DROP TABLE t_final_nullable_key_index;

-- both NULLs are in one granule: ik stores them as one entry with the value 1 under it, ia stores 1 and 2
DROP TABLE IF EXISTS t_final_nullable_key_granule;
CREATE TABLE t_final_nullable_key_granule (n UInt64, k Nullable(UInt64), ver UInt64,
    INDEX ik k TYPE set(0) GRANULARITY 1, INDEX ia assumeNotNull(k) TYPE set(0) GRANULARITY 1)
ENGINE = ReplacingMergeTree(ver) PRIMARY KEY n ORDER BY (n, k)
SETTINGS allow_nullable_key = 1, index_granularity = 100, index_granularity_bytes = '10Mi', nullable_serialization_version = 'basic';
SYSTEM STOP MERGES t_final_nullable_key_granule;
INSERT INTO t_final_nullable_key_granule SELECT 0, nullIf(number, number), number FROM numbers(1, 2) SETTINGS optimize_on_insert = 0;
SELECT 'one granule', groupArray(ver) FROM t_final_nullable_key_granule FINAL WHERE assumeNotNull(k) = 2;
SELECT 'one granule lambda', groupArray(ver) FROM t_final_nullable_key_granule FINAL WHERE has(arrayMap(x -> assumeNotNull(x), [k]), 2);
SELECT 'one granule without FINAL', groupArray(ver) FROM t_final_nullable_key_granule WHERE assumeNotNull(k) = 2;
SELECT 'skipped for assumeNotNull(k) = 3', groupArray(trimLeft(explain) AS line)
FROM (EXPLAIN indexes = 1 SELECT ver FROM t_final_nullable_key_granule FINAL WHERE assumeNotNull(k) = 3) WHERE line IN ('Name: ik', 'Name: ia', 'Granules: 0/1');
SELECT 'skipped for k = 2', groupArray(trimLeft(explain) AS line)
FROM (EXPLAIN indexes = 1 SELECT ver FROM t_final_nullable_key_granule FINAL WHERE k = 2) WHERE line IN ('Name: ik', 'Name: ia', 'Granules: 0/1');
DROP TABLE t_final_nullable_key_granule;

DROP TABLE IF EXISTS t_final_nullable_key_partition;
CREATE TABLE t_final_nullable_key_partition (n UInt64, k Nullable(UInt64), ver UInt64)
ENGINE = ReplacingMergeTree(ver) PARTITION BY assumeNotNull(k) ORDER BY (n, k)
SETTINGS allow_nullable_key = 1, index_granularity = 100, index_granularity_bytes = '10Mi', nullable_serialization_version = 'basic';
SYSTEM STOP MERGES t_final_nullable_key_partition;
INSERT INTO t_final_nullable_key_partition SELECT number, nullIf(toUInt64(1), toUInt64(1)), 1 FROM numbers(1000);
INSERT INTO t_final_nullable_key_partition SELECT number, nullIf(toUInt64(2), toUInt64(2)), 2 FROM numbers(1000);
SELECT 'partitions', arraySort(groupUniqArray(partition)) FROM system.parts
WHERE database = currentDatabase() AND table = 't_final_nullable_key_partition' AND active;
SELECT 'partitions merged', groupArray(ver) FROM t_final_nullable_key_partition FINAL WHERE n = 0;
SELECT 'partition pruning', groupArray(ver) FROM t_final_nullable_key_partition FINAL WHERE n = 0 AND assumeNotNull(k) = 1
SETTINGS optimize_move_to_prewhere = 0;
SELECT 'partition pruning off', groupUniqArray(trimLeft(explain) AS line)
FROM (EXPLAIN indexes = 1 SELECT ver FROM t_final_nullable_key_partition FINAL WHERE n = 0 AND assumeNotNull(k) = 1 SETTINGS optimize_move_to_prewhere = 0) WHERE line LIKE 'Parts: %';
DROP TABLE t_final_nullable_key_partition;

-- a sparse k reads back 0 under a NULL, while the partitions are 1 and 2,
-- so pruning is unsafe even though the sorting key has the partition expression
DROP TABLE IF EXISTS t_final_nullable_key_partition_sparse;
CREATE TABLE t_final_nullable_key_partition_sparse (n UInt64, k Nullable(UInt64), ver UInt64)
ENGINE = ReplacingMergeTree(ver) PARTITION BY assumeNotNull(k) ORDER BY (n, k, assumeNotNull(k))
SETTINGS allow_nullable_key = 1, serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse',
    ratio_of_defaults_for_sparse_serialization = 0;
SYSTEM STOP MERGES t_final_nullable_key_partition_sparse;
INSERT INTO t_final_nullable_key_partition_sparse SELECT number, nullIf(toUInt64(1), toUInt64(1)), 1 FROM numbers(1000);
INSERT INTO t_final_nullable_key_partition_sparse SELECT number, nullIf(toUInt64(2), toUInt64(2)), 2 FROM numbers(1000);
SELECT 'sparse partition', count() = uniqExact(n, assumeNotNull(k)), countIf(assumeNotNull(k) = 0) = (SELECT count() FROM t_final_nullable_key_partition_sparse FINAL WHERE assumeNotNull(k) = 0)
FROM t_final_nullable_key_partition_sparse FINAL;
SELECT 'sparse partition pruning off', groupUniqArray(trimLeft(explain) AS line)
FROM (EXPLAIN indexes = 1 SELECT ver FROM t_final_nullable_key_partition_sparse FINAL WHERE n = 0 AND assumeNotNull(k) = 1 SETTINGS optimize_move_to_prewhere = 0) WHERE line LIKE 'Parts: %';
DROP TABLE t_final_nullable_key_partition_sparse;

-- without assumeNotNull every NULL is in one partition, so pruning stays, also when k is not in the primary key
DROP TABLE IF EXISTS t_final_nullable_key_partition_plain;
CREATE TABLE t_final_nullable_key_partition_plain (n UInt64, k Nullable(UInt64), ver UInt64)
ENGINE = ReplacingMergeTree(ver) PARTITION BY k PRIMARY KEY n ORDER BY (n, k) SETTINGS allow_nullable_key = 1;
INSERT INTO t_final_nullable_key_partition_plain VALUES (0, 1, 1);
INSERT INTO t_final_nullable_key_partition_plain VALUES (0, 2, 1);
SELECT 'partition pruning kept', countIf(trimLeft(explain) = 'Parts: 1/2')
FROM (EXPLAIN indexes = 1 SELECT ver FROM t_final_nullable_key_partition_plain FINAL WHERE n = 0 AND k = 1);
DROP TABLE t_final_nullable_key_partition_plain;
