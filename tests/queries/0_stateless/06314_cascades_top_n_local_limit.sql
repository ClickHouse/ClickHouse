-- The per-node sort of a two-stage top-N in a Cascades distributed plan has a `Limit` step directly above it.
-- A worker optimizes its fragment again, and its top-N filter and its lazy materialization apply only to a
-- `Limit` step directly above a `Sorting` step.

DROP TABLE IF EXISTS t_cascades_local_top_n;

CREATE TABLE t_cascades_local_top_n (a UInt64, r UInt64, b String, payload String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', auto_statistics_types = '';
-- a merge between planning and the worker read would invalidate the planned part names
SYSTEM STOP MERGES t_cascades_local_top_n;
INSERT INTO t_cascades_local_top_n SELECT number, cityHash64(number), toString(number), leftPad(toString(number), 200, 'p') FROM numbers(100000);
INSERT INTO t_cascades_local_top_n SELECT number + 100000, cityHash64(number + 100000), toString(number), leftPad(toString(number), 200, 'q') FROM numbers(100000);

SET enable_cascades_optimizer = 1, make_distributed_plan = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- Without it a rejected plan runs locally and still gives the correct result.
SET distributed_plan_fallback_to_local_execution = 0;
SET param__internal_cascades_cluster_node_count = 4;
-- A large table-size hint makes Cascades always read the table on several nodes.
SET param__internal_join_table_stat_hints = '{"t_cascades_local_top_n": {"cardinality": 100000000, "avg_row_bytes": 220}}';

SELECT '-- the local limit is below the gather and keeps limit + offset rows';
EXPLAIN SELECT a, payload FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 OFFSET 25
SETTINGS explain_query_plan_default = 'pretty';

SELECT '-- exact_rows_before_limit: one sort on one node, no local limit';
EXPLAIN SELECT a, payload FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 OFFSET 25
SETTINGS explain_query_plan_default = 'pretty', exact_rows_before_limit = 1;

SELECT '-- the same rows as the plan on one node';
SELECT a, b, substring(payload, 1, 4) FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 OFFSET 25
SETTINGS make_distributed_plan = 0;
SELECT a, b, substring(payload, 1, 4) FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 OFFSET 25;
SELECT a, substring(payload, 1, 4) FROM t_cascades_local_top_n ORDER BY r DESC LIMIT 4
SETTINGS make_distributed_plan = 0;
SELECT a, substring(payload, 1, 4) FROM t_cascades_local_top_n ORDER BY r DESC LIMIT 4;

-- Lazy materialization in the workers: `payload` is read only for the rows that the local top-N keeps.
-- The top-N filter gives a part of the same gain in another way, so it is off here.
SELECT a, payload FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 FORMAT Null
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 1000,
    use_top_k_dynamic_filtering = 0, log_comment = '06314_lazy_on';
SELECT a, payload FROM t_cascades_local_top_n ORDER BY b, a LIMIT 5 FORMAT Null
SETTINGS query_plan_optimize_lazy_materialization = 0,
    use_top_k_dynamic_filtering = 0, log_comment = '06314_lazy_off';

-- The top-N filter in the workers: after the first blocks, `payload` is read only for the rows that can be in
-- the local top-N. Small blocks and one stream for each worker make the first blocks a small part of the table.
SELECT a, payload FROM t_cascades_local_top_n ORDER BY r LIMIT 5 FORMAT Null
SETTINGS use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000,
    query_plan_optimize_lazy_materialization = 0,
    max_threads = 1, max_streams_for_merge_tree_reading = 1, max_block_size = 1024, log_comment = '06314_filter_on';
SELECT a, payload FROM t_cascades_local_top_n ORDER BY r LIMIT 5 FORMAT Null
SETTINGS use_top_k_dynamic_filtering = 0, use_skip_indexes_for_top_k = 0, query_plan_optimize_lazy_materialization = 0,
    max_threads = 1, max_streams_for_merge_tree_reading = 1, max_block_size = 1024, log_comment = '06314_filter_off';

SYSTEM FLUSH LOGS query_log;

-- The workers read the data, and each fragment has its own entry in `system.query_log`. The entry of the initial
-- query is the one in the database of this test; all the entries of a query have its `initial_query_id`.
-- `argMax` takes the last run when the test runs more than once.
WITH
    initial_queries AS
    (
        SELECT log_comment, argMax(initial_query_id, event_time_microseconds) AS id
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
            AND log_comment LIKE '06314_%'
        GROUP BY log_comment
    ),
    read_by_query AS
    (
        SELECT initial_queries.log_comment AS name, sum(query_log.read_bytes) AS bytes
        FROM system.query_log AS query_log INNER JOIN initial_queries ON query_log.initial_query_id = initial_queries.id
        WHERE query_log.event_date >= yesterday() AND query_log.type = 'QueryFinish'
        GROUP BY name
    )
SELECT
    -- `> 0`: a query that is not in the log has 0 bytes, which would pass the comparison.
    sumIf(bytes, name = '06314_lazy_on') > 0
        AND sumIf(bytes, name = '06314_lazy_on') * 4 < sumIf(bytes, name = '06314_lazy_off') AS lazy_materialization_reads_less,
    sumIf(bytes, name = '06314_filter_on') > 0
        AND sumIf(bytes, name = '06314_filter_on') * 2 < sumIf(bytes, name = '06314_filter_off') AS top_n_filter_reads_less
FROM read_by_query
SETTINGS make_distributed_plan = 0
FORMAT Vertical;

-- A `minmax` index on the sort column. A node reads the marks that the initiator assigned to it, so its index
-- analysis must not keep only the granules with the top rows of all the parts that the node sees.
DROP TABLE IF EXISTS t_cascades_local_top_n_index;
DROP TABLE IF EXISTS t_cascades_local_top_n_incoming;
DROP TABLE IF EXISTS t_cascades_local_top_n_result;

CREATE TABLE t_cascades_local_top_n_index
(p UInt32, k UInt32, score UInt32, payload String, INDEX score_minmax score TYPE minmax GRANULARITY 1)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', auto_statistics_types = '';
CREATE TABLE t_cascades_local_top_n_incoming AS t_cascades_local_top_n_index;
CREATE TABLE t_cascades_local_top_n_result (score UInt32) ENGINE = Memory;
SYSTEM STOP MERGES t_cascades_local_top_n_index;
-- One part. The smallest scores are in its last granule, so most nodes have none of them in their marks.
INSERT INTO t_cascades_local_top_n_index SELECT 0, number, 200010 - number, concat('row ', toString(number)) FROM numbers(200000);
INSERT INTO t_cascades_local_top_n_incoming VALUES (1, 0, 0, 'new part');

SET param__internal_join_table_stat_hints = '{"t_cascades_local_top_n_index": {"cardinality": 100000000, "avg_row_bytes": 30}}';
SET use_skip_indexes_for_top_k = 1, use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 1000;

SELECT '-- a minmax index on the sort column: the same rows as the plan on one node';
SELECT score, payload FROM t_cascades_local_top_n_index ORDER BY score LIMIT 3 SETTINGS make_distributed_plan = 0;
SELECT score, payload FROM t_cascades_local_top_n_index ORDER BY score LIMIT 3;
SELECT score, payload FROM t_cascades_local_top_n_index ORDER BY score DESC LIMIT 2 SETTINGS make_distributed_plan = 0;
SELECT score, payload FROM t_cascades_local_top_n_index ORDER BY score DESC LIMIT 2;

-- A part with a smaller score appears after the plan is made: with one thread, the commands of `PARALLEL WITH` make
-- the plan of the `SELECT`, attach the part, and then run the plan. The nodes see the new part, but no node has its
-- marks. The result is one row in each order of the commands: the smallest score before or after the new part.
SELECT '-- a part that appears between the plan and the read';
SET max_threads = 1;
INSERT INTO t_cascades_local_top_n_result SELECT score FROM t_cascades_local_top_n_index ORDER BY score LIMIT 1
PARALLEL WITH ALTER TABLE t_cascades_local_top_n_index ATTACH PARTITION 1 FROM t_cascades_local_top_n_incoming;
SELECT count() FROM t_cascades_local_top_n_result SETTINGS make_distributed_plan = 0;

DROP TABLE t_cascades_local_top_n_index;
DROP TABLE t_cascades_local_top_n_incoming;
DROP TABLE t_cascades_local_top_n_result;
DROP TABLE t_cascades_local_top_n;
