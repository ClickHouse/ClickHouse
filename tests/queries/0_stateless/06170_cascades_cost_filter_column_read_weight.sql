-- The parameter `filter_column_read_weight` of the Cascades cost config.
-- The query reads the wide column `s` only for its filter, so `s` is not in the output of the read.
-- With weight 0 the read looks small, and the fixed cost of the exchange keeps the plan in one task.
-- With weight 1 the bytes of `s` count, and the distributed plan wins. The costs differ by a factor of 5 or more.
-- Each config sets `row_cost` 1 and `task_start_overhead` 0: the fixed cost of the exchange is then 30000 * 32 units,
-- about 1 MB of read.

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
-- The filter must be in `PREWHERE`, and `s` must not be in the output of the read.
SET optimize_move_to_prewhere = 1;
SET query_plan_optimize_prewhere = 1;
SET apply_string_filters_during_scan = 1;
SET query_plan_remove_unused_columns = 1;
SET param__internal_cascades_cluster_node_count = 2;

DROP TABLE IF EXISTS t_cost_filter_column;
-- A wide part: the size of each column is known, and the width of the filter column comes from it.
CREATE TABLE t_cost_filter_column (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
-- 20000 rows of 1000 bytes: the read of `s` is about 20 MB.
INSERT INTO t_cost_filter_column SELECT number, leftPad(toString(number), 1000, 'a') FROM numbers(20000);

SELECT 'weight 0: the bytes of the filter column do not count';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 0}';
EXPLAIN SELECT count() FROM t_cost_filter_column WHERE s LIKE '%b%';

SELECT 'weight 1: the bytes of the filter column count';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 1}';
EXPLAIN SELECT count() FROM t_cost_filter_column WHERE s LIKE '%b%';

-- The same choice for a table with column statistics. The read then gets its statistics when the plan goes into
-- the memo, not from the derivation that the cases above use.
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_cost_filter_column_stats;
CREATE TABLE t_cost_filter_column_stats (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = 'basic, uniq_v2', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_cost_filter_column_stats SELECT number, leftPad(toString(number), 1000, 'a') FROM numbers(20000);

SELECT 'column statistics, weight 0';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 0}';
EXPLAIN SELECT count() FROM t_cost_filter_column_stats WHERE s LIKE '%b%';

SELECT 'column statistics, weight 1';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 1}';
EXPLAIN SELECT count() FROM t_cost_filter_column_stats WHERE s LIKE '%b%';

-- The same choice for a compact part. It has no size for each column, so the width of the filter column comes
-- from its type and from the size of the part.
DROP TABLE IF EXISTS t_cost_filter_column_compact;
CREATE TABLE t_cost_filter_column_compact (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_cost_filter_column_compact SELECT number, leftPad(toString(number), 1000, 'a') FROM numbers(20000);

SELECT 'compact part, weight 0';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 0}';
EXPLAIN SELECT count() FROM t_cost_filter_column_compact WHERE s LIKE '%b%';

SELECT 'compact part, weight 1';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 1}';
EXPLAIN SELECT count() FROM t_cost_filter_column_compact WHERE s LIKE '%b%';

-- The same choice for a table with a hint of the row width. The hint replaces the sizes of the parts, and it has
-- no width for a column that is not in the output of the read. Such a column gets the width of its type, 64 bytes
-- for a `String`, so the case uses weight 1000 for the same large difference of the costs.
SET use_statistics = 0;
SET param__internal_join_table_stat_hints = '{"t_cost_filter_column": {"cardinality": 20000, "avg_row_bytes": 8}}';

SELECT 'row width hint, weight 0';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 0}';
EXPLAIN SELECT count() FROM t_cost_filter_column WHERE s LIKE '%b%';

SELECT 'row width hint, weight 1000';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1, "task_start_overhead": 0, "filter_column_read_weight": 1000}';
EXPLAIN SELECT count() FROM t_cost_filter_column WHERE s LIKE '%b%';

SELECT 'a negative value is not accepted';
SET param__internal_cascades_cost_config = '{"filter_column_read_weight": -1}';
EXPLAIN SELECT count() FROM t_cost_filter_column WHERE s LIKE '%b%'; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_cost_filter_column;
DROP TABLE t_cost_filter_column_stats;
DROP TABLE t_cost_filter_column_compact;
