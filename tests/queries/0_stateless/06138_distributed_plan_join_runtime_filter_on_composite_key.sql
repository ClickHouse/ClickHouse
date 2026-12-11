-- Tags: no-old-analyzer

-- The runtime filter on the tuple of the keys of a multi-key JOIN is sent between the stages of a distributed plan
-- like the filter of a single key: as an exact set of tuples, or as a Bloom filter.

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

-- All the 300 x 300 pairs on the left side, and 300 pairs on the right side with every value of each key.
CREATE TABLE fact (k1 UInt32, k2 UInt32, s LowCardinality(String), n Nullable(UInt32), v UInt64) ENGINE = MergeTree ORDER BY (k1, k2);
CREATE TABLE dim (k1 UInt32, k2 UInt32, s LowCardinality(String), n Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fact SELECT number % 300, intDiv(number, 300), toString(number % 300), if(intDiv(number, 300) % 10 = 0, NULL, intDiv(number, 300)), number FROM numbers(90000);
INSERT INTO dim SELECT number, (number * 7 + 1) % 300, toString(number), if(number % 4 = 0, NULL, (number * 7 + 1) % 300) FROM numbers(300);

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_parallel_replicas = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0;
SET distributed_plan_default_reader_bucket_count = 8;
SET distributed_plan_join_runtime_filters = 1;
SET max_rows_to_group_by = 0;

SELECT '-- exact set';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06138_exact_on';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06138_exact_off', join_runtime_filter_on_composite_key = 0;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS enable_join_runtime_filters = 0;

SELECT '-- bloom filter';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06138_bloom_on', join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06138_bloom_off', join_runtime_filter_exact_values_limit = 10, join_runtime_filter_on_composite_key = 0;

-- The elements of the tuple are hashed one by one: a `LowCardinality` key by its values, and a NULL key matches nothing.
SELECT '-- LowCardinality and Nullable keys';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.s = d.s AND f.n = d.n;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.s = d.s AND f.n = d.n SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.s = d.s AND f.n = d.n SETTINGS enable_join_runtime_filters = 0;

-- A key that is a tuple itself: a NULL inside it is equal to a NULL at the same place of another tuple.
SELECT '-- tuple as a key';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON (f.k1, f.n) = (d.k1, d.n);
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON (f.k1, f.n) = (d.k1, d.n) SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON (f.k1, f.n) = (d.k1, d.n) SETTINGS enable_join_runtime_filters = 0;

SET make_distributed_plan = 0;

SYSTEM FLUSH LOGS query_log;

-- The build tasks, `stage_<n>` under the `initial_query_id` of the query, count the filter states that they send
-- (`RuntimeFilterStatesSent`): the filter on the tuple adds its states. Whether the filters of the single keys are
-- sent does not depend on the setting.
SELECT '-- the filter on the tuple is sent';
SELECT
    sumIf(sent, log_comment = '06138_exact_on') > sumIf(sent, log_comment = '06138_exact_off'),
    sumIf(sent, log_comment = '06138_bloom_on') > sumIf(sent, log_comment = '06138_bloom_off')
FROM
(
    SELECT initiator.log_comment AS log_comment, task.ProfileEvents['RuntimeFilterStatesSent'] AS sent
    FROM system.query_log AS task
    INNER JOIN
    (
        SELECT query_id, log_comment
        FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday()
            AND current_database = currentDatabase() AND log_comment LIKE '06138\\_%'
    ) AS initiator ON task.initial_query_id = initiator.query_id
    WHERE task.type = 'QueryFinish' AND task.event_date >= yesterday() AND task.query LIKE 'stage\\_%'
);

DROP TABLE fact;
DROP TABLE dim;
