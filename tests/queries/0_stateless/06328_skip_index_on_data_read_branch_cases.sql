-- Read-time skip-index pruning (`use_skip_indexes_on_data_read`, the "Data Skipping Indexes" section of
-- docs/en/engines/table-engines/mergetree-family/mergetree.md) decides per part how many granules a read
-- touches, never which rows the query sees. The three cases below take alternative paths of
-- `MergeTreeSkipIndexReader::read` and assert the visible rows together with the per-part pruning each
-- path implies, read back from system.query_log: 1. a projection part is never pruned by the global row
-- index `_part_starting_offset + _part_offset`, because a projection stores the parent part's offset
-- (MergeTreeIndexReadResultPool.cpp:246-249); 2. a part whose granules the read-time primary key
-- condition dropped leaves its skip index unread, while the same index on the same data is recorded as
-- soon as a filter reaches it; 3. a top-K read over a table without any skip index prunes granules by
-- the primary index the read result carries.

-- An implicit minmax-count projection would answer `count()` from the part metadata, without any read;
-- `max_rows_to_read` is checked against the row estimate of the index analysis, so it turns the
-- read-time filtering - the subject here - off; and `force_primary_key_reverse_order` would make the
-- projection of case 1 sort like its parent, so it has to be off before every CREATE.
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0,
    optimize_use_implicit_projections = 0, max_rows_to_read = 0, force_primary_key_reverse_order = 0,
    log_queries = 1;
-- 1. The join runtime filter on the global row index is carried over to the read from the normal
-- projection, where it must not prune: a granule of a projection part holds no consecutive range of it.
DROP TABLE IF EXISTS t_sidr_proj;
CREATE TABLE t_sidr_proj (k UInt64, a UInt64, PROJECTION p_by_a (SELECT k, a, _part_offset ORDER BY a))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0, allow_part_offset_column_in_projections = 1;
SYSTEM STOP MERGES t_sidr_proj;
-- `a = 1023 - k` reverses the parent order, so a projection granule holds the indexes of parent rows
-- that sit in a different granule of the parent part.
INSERT INTO t_sidr_proj SELECT number, 1023 - number FROM numbers(1024);
-- `tryAddJoinRuntimeFilter` builds a filter only for the hash algorithms, gated reading skips the
-- read-time index analysis as redundant, and which side builds the filter decides whether the read can
-- be pruned at all: the randomized `join_algorithm`, gating, join-order perturbation and the distributed
-- plans are therefore all pinned here.
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1,
    join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', enable_join_seal_gated_reading = 0,
    query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false',
    enable_parallel_replicas = 0, make_distributed_plan = 0;

-- `a` spans [0, 1023], so the range on the projection's key keeps every row, and exactly one row carries
-- the global row index 1000: both reads return that row and only it, so the branch, not the result, is
-- what the two query_log rows below separate. `force_optimize_projection_name` fails the first query if
-- the projection was not read.
SELECT 'projection_read', count()
FROM t_sidr_proj AS f, (SELECT toUInt64(1000) AS x) AS b
WHERE f.a < 1024 AND f._part_starting_offset + f._part_offset = b.x
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p_by_a', log_comment = '06328_proj';

SELECT 'base_table_read', count()
FROM t_sidr_proj AS f, (SELECT toUInt64(1000) AS x) AS b
WHERE f.a < 1024 AND f._part_starting_offset + f._part_offset = b.x
SETTINGS optimize_use_projections = 0, log_comment = '06328_base';

DROP TABLE t_sidr_proj;
-- 2. The runtime filter is a key of the primary key and of a minmax skip index at once. In the two parts
-- whose key range it excludes the primary key condition drops every granule before the skip index.
DROP TABLE IF EXISTS t_sidr_rf;
CREATE TABLE t_sidr_rf (id UInt64, k UInt64, INDEX idx_k k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t_sidr_rf;
INSERT INTO t_sidr_rf SELECT number, number FROM numbers(128);
INSERT INTO t_sidr_rf SELECT number + 1000, number FROM numbers(128);
INSERT INTO t_sidr_rf SELECT number + 2000, number FROM numbers(128);

SELECT 'runtime_filter_prunes_two_parts', count()
FROM t_sidr_rf AS f, (SELECT toUInt64(5) AS i, toUInt64(5) AS w) AS b
WHERE f.id = b.i AND f.k = b.w
SETTINGS log_comment = '06328_rf';
-- The same table, index and filter value, but the filter is no longer on the primary key, so no part
-- loses its granules before the skip index: `idx_k` drops granules in all three parts and is recorded,
-- which tells an unread index apart from one that was read and dropped nothing.
SELECT 'runtime_filter_reads_index', count()
FROM t_sidr_rf AS f, (SELECT toUInt64(5) AS w) AS b
WHERE f.k = b.w
SETTINGS log_comment = '06328_rf_idx';

DROP TABLE t_sidr_rf;
-- 3. A top-K read over a table with no skip index still gets a reader, to prune granules by the primary
-- index. The threshold column must be a key column other than the first: for the first one the read is
-- expected in sorting-key order and the dynamic filter is dropped then (optimizeTopK.cpp:230-237). The
-- pruning compares the granule bounds of that column, which the loaded primary index keeps only while the
-- key column before it rarely changes (`primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`
-- is 0.9): a constant `p` keeps `v`, a `p` that changes at every mark drops it and leaves nothing to
-- prune with, so the read result carries no primary index.
DROP TABLE IF EXISTS t_sidr_topk_kept;
DROP TABLE IF EXISTS t_sidr_topk_dropped;
CREATE TABLE t_sidr_topk_kept (p UInt8, v UInt64) ENGINE = MergeTree ORDER BY (p, v)
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_sidr_topk_dropped AS t_sidr_topk_kept;
SYSTEM STOP MERGES t_sidr_topk_kept;
SYSTEM STOP MERGES t_sidr_topk_dropped;
INSERT INTO t_sidr_topk_kept SELECT 0, number FROM numbers(1024);
INSERT INTO t_sidr_topk_dropped SELECT intDiv(number, 16), number FROM numbers(1024);
-- Whether the sorting publishes a threshold at all is decided by the randomized top-K settings, so they
-- are pinned. One thread and a block of four granules make the sorting publish its threshold after the
-- first block, while the rest of the part is still unread; both reads return the same five rows.
SELECT 'topk_primary_key', groupArray(v) FROM (SELECT v FROM t_sidr_topk_kept ORDER BY v LIMIT 5)
SETTINGS use_top_k_dynamic_filtering = 1, use_skip_indexes_for_top_k = 0, optimize_read_in_order = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, max_block_size = 64, max_threads = 1, log_comment = '06328_topk_kept';
SELECT 'topk_primary_key', groupArray(v) FROM (SELECT v FROM t_sidr_topk_dropped ORDER BY v LIMIT 5)
SETTINGS use_top_k_dynamic_filtering = 1, use_skip_indexes_for_top_k = 0, optimize_read_in_order = 0,
    query_plan_max_limit_for_top_k_optimization = 1000, max_block_size = 64, max_threads = 1, log_comment = '06328_topk_dropped';

DROP TABLE t_sidr_topk_kept;
DROP TABLE t_sidr_topk_dropped;
SYSTEM FLUSH LOGS query_log;
-- One row per query, from its newest entry only, so a repeated run in a shared database adds no row.
-- The base table read considers its granules for pruning by the global row index and drops some; the
-- read from the projection part considers none, which is the only difference between the two.
SELECT 'global_row_index_pruning', log_comment, argMax(ProfileEvents['RuntimeFilterGranulesConsidered'] > 0, event_time_microseconds), argMax(ProfileEvents['RuntimeFilterGranulesDropped'] > 0, event_time_microseconds)
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment IN ('06328_base', '06328_proj') AND type != 'QueryStart' GROUP BY log_comment ORDER BY log_comment;
-- All granules but the one holding the matching row are dropped at read time, and no skip index excluded
-- a granule: the two pruned parts lost every granule to the primary key condition alone.
SELECT 'runtime_filter_pruning', argMax(ProfileEvents['RuntimeFilterGranulesConsidered'] - ProfileEvents['RuntimeFilterGranulesDropped'], event_time_microseconds), argMax(ProfileEvents['RuntimeFilterGranulesDropped'] > 0, event_time_microseconds), argMax(length(used_data_skipping_indices), event_time_microseconds)
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '06328_rf' AND type != 'QueryStart';
SELECT 'runtime_filter_index_read', argMax(length(used_data_skipping_indices), event_time_microseconds)
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '06328_rf_idx' AND type != 'QueryStart';
-- Only the read whose primary index still holds the threshold column skips granules by it.
SELECT 'topk_primary_key_pruning', log_comment, argMax(ProfileEvents['TopKGranulesSkippedByPrimaryKey'] > 0, event_time_microseconds)
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment IN ('06328_topk_kept', '06328_topk_dropped') AND type != 'QueryStart' GROUP BY log_comment ORDER BY log_comment;
