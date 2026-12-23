-- A MergeTree read reorders its PREWHERE steps by what they have cost and rejected in the tasks read so far.
-- Steps that move:
--  1. pair: red if the setting doesn't gate it, the result changes, or as many rows are read for the conditions as in the planned order.
--  2. threads: red if the result changes, or no task reorders, when several streams measure and choose at once.
--  3. in_order_key: red if a moved step drops the key columns that reading in the order of the key adds to the output of PREWHERE.
--  4. row_policy, deleted: red if the result changes, or no task reorders, behind the step of a row policy or of a lightweight delete.
--  5. filter_column: red if a reordered task returns its PREWHERE column to the readers behind it.
-- Steps that stay:
--  6. few_granules: red if a step moves on fewer granules than a trial takes.

-- One stream reads the parts in order, so the later ones see what the earlier ones measured.
SET max_threads = 1;
-- Calls of 8 granules: on smaller ones a step's fixed cost per call sets its cost per row.
SET max_block_size = 65536;
-- An earlier query's cache would skip the granules `y = 0` empties before any step runs.
SET use_query_condition_cache = 0;
-- Both conditions in PREWHERE, each a step of its own, which the read may reorder.
SET optimize_move_to_prewhere = 1, enable_multiple_prewhere_read_steps = 1, allow_reorder_prewhere_conditions = 1;
-- The profile events of a read are counted on one node.
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_small;
DROP TABLE IF EXISTS t_key;

-- Granules of 8192 rows, wide parts, one per INSERT, no statistics: the counts and the planned order assume them.
-- Planned by column size: the weak `x < ...` (passes 95%) first, the selective `y = 0` (1.6%, in a quarter of each part's first
-- granule) second. Once measured, the later parts run `y = 0` first and read `x` only for its granules.
CREATE TABLE t_order (id UInt64, x UInt32 CODEC(NONE), y UInt64 CODEC(NONE), z UInt8) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '',
    max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(0, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(131072, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(262144, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(393216, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(524288, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(655360, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(786432, 131072);
INSERT INTO t_order SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)), number % 7 FROM numbers(917504, 131072);

SELECT 'pair';
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 0, log_comment = '06373_off';
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06373_pair';

-- Four streams share what they measure: each reads several tasks, and its later ones see what all four have measured.
-- Calls of one granule give no cost per row, so `y = 0` moves by the rows it rejects, however long a call took.
SELECT 'threads';
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, max_threads = 4, max_block_size = 8192, log_comment = '06373_threads';

-- Parts that overlap by half. The read is in the order of the key, whose columns `x` and `y` the conditions read.
CREATE TABLE t_key (id UInt64, x UInt32 CODEC(NONE), y UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY (id, x, y)
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES t_key;
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(0, 131072);
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(65536, 131072);
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(131072, 131072);
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(196608, 131072);
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(262144, 131072);
INSERT INTO t_key SELECT number, intHash32(number), if(number % 131072 < 2048, 0, 1 + intHash64(number)) FROM numbers(327680, 131072);
SELECT 'in_order_key';
SELECT count(), sum(id) FROM (SELECT id FROM t_key WHERE x < 4080218931 AND y = 0 ORDER BY id LIMIT 9000)
SETTINGS merge_tree_adaptive_prewhere_step_order = 0, optimize_read_in_order = 1;
SELECT count(), sum(id) FROM (SELECT id FROM t_key WHERE x < 4080218931 AND y = 0 ORDER BY id LIMIT 9000)
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, optimize_read_in_order = 1, log_comment = '06373_in_order_key';

-- The policy's filter is the first PREWHERE step and never moves; the two behind it do.
DROP ROW POLICY IF EXISTS 06373_policy ON t_order;
CREATE ROW POLICY 06373_policy ON t_order USING z != 3 TO ALL;
SELECT 'row_policy';
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06373_row_policy';
DROP ROW POLICY 06373_policy ON t_order;

-- The deleted rows are removed by a step ahead of the PREWHERE steps.
DELETE FROM t_order WHERE z = 5;
SELECT 'deleted';
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(id) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06373_deleted';

-- `d` is absent from the parts, and its default reads a column named as the result of the PREWHERE, absent too: 42 in every row.
ALTER TABLE t_order ADD COLUMN `and(less(__table1.x, 4080218931_UInt32), equals(__table1.y, 0_UInt8))` UInt8 DEFAULT 42;
ALTER TABLE t_order ADD COLUMN d UInt64 DEFAULT `and(less(__table1.x, 4080218931_UInt32), equals(__table1.y, 0_UInt8))`;
SELECT 'filter_column';
SELECT count(), sum(d) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 0;
SELECT count(), sum(d) FROM t_order WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06373_filter_column';

-- Two parts of 8 granules: the first measures fewer than the 16 a trial takes, so the second runs the planned order.
CREATE TABLE t_small (id UInt64, x UInt32 CODEC(NONE), y UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, auto_statistics_types = '';
SYSTEM STOP MERGES t_small;
INSERT INTO t_small SELECT number, intHash32(number), if(number % 65536 < 1024, 0, 1 + intHash64(number)) FROM numbers(0, 65536);
INSERT INTO t_small SELECT number, intHash32(number), if(number % 65536 < 1024, 0, 1 + intHash64(number)) FROM numbers(65536, 65536);
SELECT 'few_granules';
SELECT count(), sum(id) FROM t_small WHERE x < 4080218931 AND y = 0
SETTINGS merge_tree_adaptive_prewhere_step_order = 1, log_comment = '06373_few_granules';

SYSTEM FLUSH LOGS query_log;
SELECT 'reordered tasks';
SELECT log_comment, ProfileEvents['MergeTreePrewhereConditionsReordered'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN
    ('06373_off', '06373_pair', '06373_threads', '06373_in_order_key', '06373_row_policy', '06373_deleted', '06373_filter_column',
     '06373_few_granules')
ORDER BY event_time_microseconds;

SELECT 'fewer rows read for the conditions than in the planned order';
SELECT log_comment, ProfileEvents['RowsReadByPrewhereReaders'] < (
    SELECT ProfileEvents['RowsReadByPrewhereReaders'] FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06373_off')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06373_pair';

DROP TABLE t_order;
DROP TABLE t_small;
DROP TABLE t_key;
