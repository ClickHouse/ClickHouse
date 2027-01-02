-- JOIN runtime filter read-time part pruning using column statistics: safety gates.
-- The row policy gate is in `05876_join_runtime_filter_statistics_part_pruning`.

SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_statistics_for_part_pruning = 1;
SET materialize_statistics_on_insert = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
SET use_query_condition_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS rf_stats_dim, rf_stats_final, rf_stats_mut, rf_stats_patch, rf_stats_modify, rf_stats_drop_col, rf_stats_drop_done;

CREATE TABLE rf_stats_dim (k UInt64, tag String) ENGINE = MergeTree ORDER BY k;
INSERT INTO rf_stats_dim SELECT number, if(number >= 5000 AND number < 5050, 'hot', 'cold') FROM numbers(10000);

-- Safety gates: `FINAL`, pending mutation, patch part, killed `MODIFY COLUMN`, row policy, `DROP COLUMN`.
CREATE TABLE rf_stats_final (id UInt64, ver UInt64, k UInt64)
ENGINE = ReplacingMergeTree(ver) ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';
SYSTEM STOP MERGES rf_stats_final;
INSERT INTO rf_stats_final SELECT number, 1, 5005 FROM numbers(1000);
INSERT INTO rf_stats_final SELECT number, 2, 99999 FROM numbers(1000);
INSERT INTO rf_stats_final SELECT number + 1000, 1, 99999 FROM numbers(1000);
INSERT INTO rf_stats_final SELECT number + 1000, 2, 5005 FROM numbers(1000);

SELECT 'final_on', count()
FROM rf_stats_final AS f FINAL INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06565_final';

SELECT 'final_off', count()
FROM rf_stats_final AS f FINAL INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS use_statistics_for_part_pruning = 0;

CREATE TABLE rf_stats_mut (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';
SYSTEM STOP MERGES rf_stats_mut;
INSERT INTO rf_stats_mut SELECT intDiv(number, 1000), number, number, number FROM numbers(10000);
ALTER TABLE rf_stats_mut UPDATE k = 5005 WHERE id < 50 SETTINGS mutations_sync = 0;

SELECT 'pending_mutation', count()
FROM rf_stats_mut AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS apply_mutations_on_fly = 1, log_comment = 'rf_stats_06565_pending_mut';

CREATE TABLE rf_stats_patch (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic', enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES rf_stats_patch;
INSERT INTO rf_stats_patch SELECT intDiv(number, 1000), number, number, number FROM numbers(10000);
UPDATE rf_stats_patch SET k = 5005 WHERE id < 50;

SELECT 'patch_part', count()
FROM rf_stats_patch AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS apply_patch_parts = 1, log_comment = 'rf_stats_06565_patch_part';

CREATE TABLE rf_stats_modify (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';
SYSTEM STOP MERGES rf_stats_modify;
INSERT INTO rf_stats_modify SELECT 0, number, 260, number FROM numbers(1000);
INSERT INTO rf_stats_modify SELECT 1, number + 1000, 50, number FROM numbers(1000);
ALTER TABLE rf_stats_modify MODIFY COLUMN k UInt8 SETTINGS mutations_sync = 0, alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'rf_stats_modify' SYNC FORMAT Null;

SELECT 'killed_modify_parity',
    (SELECT count() FROM rf_stats_modify AS f INNER JOIN (SELECT toUInt8(4) AS k) AS d ON f.k = d.k SETTINGS use_statistics_for_part_pruning = 1),
    (SELECT count() FROM rf_stats_modify AS f INNER JOIN (SELECT toUInt8(4) AS k) AS d ON f.k = d.k SETTINGS use_statistics_for_part_pruning = 0);

-- Pending `DROP` + `ADD` of `k` must not prune.
CREATE TABLE rf_stats_drop_col (p UInt8, id UInt64, k UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';
SYSTEM STOP MERGES rf_stats_drop_col;
INSERT INTO rf_stats_drop_col SELECT intDiv(number, 1000), number, number FROM numbers(10000);
ALTER TABLE rf_stats_drop_col DROP COLUMN k SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE rf_stats_drop_col ADD COLUMN k UInt64 DEFAULT 5005;

SELECT 'pending_drop_add_col', count()
FROM rf_stats_drop_col AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06565_pending_drop_add_col';

-- A finished `DROP` of another column still prunes `k`.
CREATE TABLE rf_stats_drop_done (p UInt8, id UInt64, k UInt64, unused UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';
INSERT INTO rf_stats_drop_done SELECT intDiv(number, 1000), number, number, number FROM numbers(10000);
ALTER TABLE rf_stats_drop_done DROP COLUMN unused SETTINGS mutations_sync = 2;

SELECT 'finished_drop_col', count()
FROM rf_stats_drop_done AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06565_finished_drop_col';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['RuntimeFilterIndexAnalysisReads'] > 0 AS reads_enabled,
    ProfileEvents['RuntimeFilterGranulesConsidered'] > 0 AS considered,
    ProfileEvents['RuntimeFilterGranulesDropped'] > 0 AS dropped
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE 'rf\_stats\_06565\_%'
ORDER BY log_comment;

DROP TABLE rf_stats_dim, rf_stats_final, rf_stats_mut, rf_stats_patch, rf_stats_modify, rf_stats_drop_col, rf_stats_drop_done;
