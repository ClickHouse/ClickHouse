-- A MergeTree read reorders the join runtime filters among its PREWHERE steps. Two of them, planned weak first (on `a`, 50%, the
-- smaller column) and selective second (on `b`, 1%): once the first part has measured them, the later ones run the selective one
-- first.
-- Filters that move:
--  1. on: red if `allow_reorder_prewhere_conditions` doesn't gate it, the result changes, or no task reorders.
--  2. shared_step: red if the step on `b` stays behind a step that two filters on `a` share.
-- Filters that stay:
--  3. anti_null_build: red if a filter moves that passes every row.
--  4. key_read_before: red if a step moves whose column another step reads too.
-- Parts that keep the planned order:
--  5. patch: red if a part with patch parts reorders, or the result changes.
--  6. default, readded: red if a part that fills a filter's column from a default reorders, or the result changes.
--  7. modified: red if a part that converts a filter's column reorders, or the query throws.

-- Runtime filters are built for every probe, and the joins run in query order on one node.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- No granule skipped by the filters' keys or by the query condition cache before the filters probe it.
SET enable_join_runtime_filters_index_analysis = 0, use_query_condition_cache = 0;
-- Every condition in PREWHERE, a step per condition group.
SET optimize_move_to_prewhere = 1, query_plan_merge_filters = 1, enable_multiple_prewhere_read_steps = 1,
    allow_reorder_prewhere_conditions = 1;
-- One thread reads the parts in order, so the later ones see what the earlier ones measured, in blocks large enough
-- to time the probe. The tables pin granules of 8192 rows, and wide parts without statistics: the planned order is by column
-- size. One part per INSERT; merges are stopped, as `readded` and `modified` need for their pending mutations.
SET max_threads = 1, max_block_size = 65536, max_insert_threads = 1;

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build_weak;
DROP TABLE IF EXISTS build_weak_shifted;
DROP TABLE IF EXISTS build_strong;
DROP TABLE IF EXISTS probe_nullable_string;
DROP TABLE IF EXISTS build_anti_string;
DROP TABLE IF EXISTS probe_patch;
DROP TABLE IF EXISTS probe_default;
DROP TABLE IF EXISTS probe_readded;
DROP TABLE IF EXISTS probe_modified;

CREATE TABLE probe (a UInt32 CODEC(NONE), b UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES probe;
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(0, 131072);
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(131072, 131072);
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(262144, 131072);
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(393216, 131072);
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(524288, 131072);
INSERT INTO probe SELECT number % 1000, intHash32(number) % 1000 FROM numbers(655360, 131072);

CREATE TABLE build_weak (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_weak SELECT number FROM numbers(500);
CREATE TABLE build_strong (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_strong SELECT number * 100 FROM numbers(10);

SELECT count(), sum(a), sum(b) FROM probe AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_on';
SELECT count(), sum(a), sum(b) FROM probe AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(a), sum(b) FROM probe AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, allow_reorder_prewhere_conditions = 0, log_comment = '06374_on_no_reorder';

-- A second join on `a`: its filter reads the same column, so it shares one step with the first. The step on `b` moves ahead.
CREATE TABLE build_weak_shifted (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO build_weak_shifted SELECT number + 200 FROM numbers(500);
SELECT count(), sum(a), sum(b) FROM probe AS p JOIN build_weak AS w ON p.a = w.k JOIN build_weak_shifted AS w2 ON p.a = w2.k
JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_shared_step_on';

-- An ANTI join on a Nullable(String) key, mostly NULL, with NULL on the build side: the join keeps the rows of a NULL key, so the
-- filter's step passes every row and stays behind. 32 bytes in a quarter of the rows keep the stored `b` larger than `a` in
-- every serialization, so the planned order filters `a` first.
CREATE TABLE probe_nullable_string (a UInt32 CODEC(NONE), b Nullable(String) CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES probe_nullable_string;
INSERT INTO probe_nullable_string SELECT number % 1000, if(intHash32(number) % 4 = 0, repeat('x', 32), NULL) FROM numbers(0, 131072);
INSERT INTO probe_nullable_string SELECT number % 1000, if(intHash32(number) % 4 = 0, repeat('x', 32), NULL) FROM numbers(131072, 131072);
CREATE TABLE build_anti_string (k Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO build_anti_string VALUES ('y'), (NULL);
SELECT count() FROM probe_nullable_string AS p JOIN build_weak AS w ON p.a = w.k LEFT ANTI JOIN build_anti_string AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_anti_null_build_on';
SELECT count() FROM probe_nullable_string AS p JOIN build_weak AS w ON p.a = w.k LEFT ANTI JOIN build_anti_string AS s ON p.b = s.k
SETTINGS enable_join_runtime_filters = 0;

-- `a != 12345` and the filter on `a` both read `a`, so neither moves, and the filter on `b` has no step to change places with.
SELECT count(), sum(a), sum(b) FROM probe AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k WHERE p.a != 12345
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_key_read_before_on';

CREATE TABLE probe_patch (a UInt32 CODEC(NONE), b UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '',
    enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES probe_patch;
INSERT INTO probe_patch SELECT number % 1000, intHash32(number) % 1000 FROM numbers(0, 262144);
INSERT INTO probe_patch SELECT number % 1000, intHash32(number) % 1000 FROM numbers(262144, 262144);
UPDATE probe_patch SET b = 0 WHERE a < 10 SETTINGS enable_lightweight_update = 1;
SELECT count(), sum(a), sum(b) FROM probe_patch AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_patch_on';

-- A column added after the parts were written, filled by a default that reads `a`, which another step reads: a part that does
-- not store the column keeps the planned order. `b` has no size in the parts, so its filter would be planned ahead of a filter
-- on `a`: the weak condition is one of the query, which is planned ahead of the runtime filters.
CREATE TABLE probe_default (a UInt32 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES probe_default;
INSERT INTO probe_default SELECT number % 1000 + 1 FROM numbers(0, 131072);
INSERT INTO probe_default SELECT number % 1000 + 1 FROM numbers(131072, 131072);
INSERT INTO probe_default SELECT number % 1000 + 1 FROM numbers(262144, 131072);
ALTER TABLE probe_default ADD COLUMN b UInt64 DEFAULT a;
SELECT count(), sum(a), sum(b) FROM probe_default AS p JOIN build_strong AS s ON p.b = s.k WHERE p.a < 500
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_default_on';
SELECT count(), sum(a), sum(b) FROM probe_default AS p JOIN build_strong AS s ON p.b = s.k WHERE p.a < 500
SETTINGS enable_join_runtime_filters = 0;

-- The same with `b` dropped and added again while the drop is pending: the parts still store the old `b`, which the reader
-- fills from the default instead.
CREATE TABLE probe_readded (a UInt32 CODEC(NONE), b UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES probe_readded;
INSERT INTO probe_readded SELECT number % 1000 + 1, 999 FROM numbers(0, 131072);
INSERT INTO probe_readded SELECT number % 1000 + 1, 999 FROM numbers(131072, 131072);
INSERT INTO probe_readded SELECT number % 1000 + 1, 999 FROM numbers(262144, 131072);
ALTER TABLE probe_readded DROP COLUMN b SETTINGS alter_sync = 0;
ALTER TABLE probe_readded ADD COLUMN b UInt64 DEFAULT a;
SELECT count(), sum(a), sum(b) FROM probe_readded AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_readded_on';
SELECT count(), sum(a), sum(b) FROM probe_readded AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS enable_join_runtime_filters = 0;

-- A pending type change: the reader converts `b` from String, which fails on the rows the filter on `a` removes. 16 bytes per
-- removed row keep the stored `b` larger than `a` in every part layout, so the planned order filters `a` first.
CREATE TABLE probe_modified (a UInt32 CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES probe_modified;
INSERT INTO probe_modified SELECT number % 1000 AS a, if(a < 500, toString(intHash32(number) % 1000), repeat('x', 16))
FROM numbers(0, 131072);
INSERT INTO probe_modified SELECT number % 1000 AS a, if(a < 500, toString(intHash32(number) % 1000), repeat('x', 16))
FROM numbers(131072, 131072);
ALTER TABLE probe_modified MODIFY COLUMN b UInt64 SETTINGS alter_sync = 0;
SELECT count(), sum(a), sum(b) FROM probe_modified AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06374_modified_on';
SELECT count(), sum(a), sum(b) FROM probe_modified AS p JOIN build_weak AS w ON p.a = w.k JOIN build_strong AS s ON p.b = s.k
SETTINGS merge_tree_adaptive_prewhere_step_order = 0;

SYSTEM FLUSH LOGS query_log;
SELECT 'reordered';
SELECT log_comment, ProfileEvents['MergeTreePrewhereConditionsReordered'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN
    ('06374_on', '06374_on_no_reorder', '06374_shared_step_on', '06374_anti_null_build_on', '06374_key_read_before_on',
     '06374_patch_on', '06374_default_on', '06374_readded_on', '06374_modified_on')
ORDER BY event_time_microseconds;

DROP TABLE probe;
DROP TABLE build_weak;
DROP TABLE build_weak_shifted;
DROP TABLE build_strong;
DROP TABLE probe_nullable_string;
DROP TABLE build_anti_string;
DROP TABLE probe_patch;
DROP TABLE probe_default;
DROP TABLE probe_readded;
DROP TABLE probe_modified;
