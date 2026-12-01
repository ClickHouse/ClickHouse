-- A filter that neither an index nor column statistics estimate gets an assumed row count for the join order
-- (`query_plan_join_order_default_filter_selectivity`). The distributed plan must not refuse to send a runtime
-- filter to such a read because of it.

DROP TABLE IF EXISTS t_site;
DROP TABLE IF EXISTS t_keys;

CREATE TABLE t_site (lid UInt64, p UInt64) ENGINE = MergeTree ORDER BY lid SETTINGS auto_statistics_types = '';
CREATE TABLE t_keys (sid UInt64) ENGINE = MergeTree ORDER BY sid SETTINGS auto_statistics_types = '';

-- The filter `p = 1` keeps all 40000 rows: 20% of them is 8000, which is less than the 9000 build keys.
INSERT INTO t_site SELECT number, 1 FROM numbers(40000);
INSERT INTO t_keys SELECT number * 4 FROM numbers(9000);

SET enable_parallel_replicas = 0;
SET use_statistics = 0;
SET query_plan_join_order_default_filter_selectivity = 0.2;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0;
SET distributed_plan_join_runtime_filters = 1;
SET max_rows_to_group_by = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;

SELECT count() FROM (SELECT lid FROM t_site WHERE p = 1) AS l, t_keys WHERE lid = sid
SETTINGS log_comment = '05963_filtered_site';

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log, text_log;

-- The decision is made on the initiator while the plan is optimized, and it is read from `system.text_log`.
SELECT countIf(message LIKE '%admitted at%') > 0 AS admitted, countIf(message LIKE '%refused at%') AS refused
FROM system.text_log
WHERE logger_name = 'joinRuntimeFilter' AND event_date >= yesterday() AND event_time >= now() - 600
    AND query_id IN (
        SELECT query_id FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '05963_filtered_site'
            AND current_database = currentDatabase() AND event_date >= yesterday());

DROP TABLE t_site;
DROP TABLE t_keys;
