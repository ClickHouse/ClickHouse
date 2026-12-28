-- Verify shipped `PREWHERE` filters and shared `FixedHashMap` publication.

SET enable_join_runtime_filters = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET optimize_move_to_prewhere = 1;
SET join_algorithm = 'hash';
-- A shipped join has no estimate of its right side, so `auto` builds two-level maps, which never become `FixedHashMap`.
SET hash_join_layout = 'serial';
-- Materialized statistics let Cascades ship the join and both reads.
SET use_statistics = 1, materialize_statistics_on_insert = 1;
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 0, "task_start_overhead": 0}';

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build;

CREATE TABLE probe (k UInt64, v String) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE build (k UInt64, c UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';

INSERT INTO probe SELECT number, toString(number) FROM numbers(200000);
-- Dense keys make the hash join use `FixedHashMap`.
INSERT INTO build SELECT number * 2, number % 2 FROM numbers(200);

SELECT count(), sum(length(v)) FROM probe JOIN build ON probe.k = build.k WHERE build.c = 1
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_cascades_optimizer = 1, distributed_plan_workers_num = 2,
    log_comment = '05366_fragment';

-- Also cover Cascades swapping join inputs after adding the filter.
SELECT count(), sum(length(v)) FROM build JOIN probe ON probe.k = build.k WHERE build.c = 1
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_cascades_optimizer = 1, distributed_plan_workers_num = 2,
    log_comment = '05366_fragment_swapped';

SYSTEM FLUSH LOGS query_log, processors_profile_log, text_log;

-- Each task builds and publishes one filter; probe reads allow only matches and bloom-filter false positives.
SELECT log_comment, sum(filters_created), sum(published), countIf(reads.query_id != ''), sum(probe_rows) BETWEEN 100 AND 1000
FROM
(
    SELECT query_id, log_comment, ProfileEvents['RuntimeFiltersCreated'] AS filters_created
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND NOT is_initial_query
      AND initial_query_id IN (SELECT argMax(query_id, event_time_microseconds) FROM system.query_log
                               WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
                                 AND log_comment IN ('05366_fragment', '05366_fragment_swapped') AND type = 'QueryFinish' AND is_initial_query
                               GROUP BY log_comment)
) AS tasks
LEFT JOIN
(
    SELECT query_id, count() AS published
    FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND message LIKE 'Published shared fixed-hash-table runtime filter%'
    GROUP BY query_id
) AS publications USING query_id
LEFT JOIN
(
    SELECT query_id, sum(output_rows) AS probe_rows
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND name LIKE 'MergeTreeSelect%' AND plan_step_description = currentDatabase() || '.probe'
    GROUP BY query_id
) AS reads ON reads.query_id = tasks.query_id
GROUP BY log_comment
ORDER BY log_comment
SETTINGS max_rows_to_read = 0;

DROP TABLE probe;
DROP TABLE build;
