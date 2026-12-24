-- Tags: no-parallel, no-fasttest
-- Disable force_primary_key_reverse_order: tests read_in_order optimization through joins, sensitive to sort direction
SET force_primary_key_reverse_order = 0;
-- Regression test: parallel replicas coordination mode mismatch with read_in_order_through_join.
-- The optimization can produce different results on the initiator and remote replicas
-- (due to differences in plan construction), leading to "Replica decided to read in Default
-- mode, not in WithOrder" LOGICAL_ERROR.
-- https://github.com/ClickHouse/ClickHouse/issues/94076
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS payloads;
DROP TABLE IF EXISTS times;

CREATE TABLE events (Time DateTime, Id String) ENGINE = MergeTree ORDER BY Time;
INSERT INTO events SELECT toDateTime('2024-01-01 00:00:00') + INTERVAL number SECOND AS Time, toString(number) AS Id FROM numbers(10000);

-- A `Join`-engine table uses `FilledJoinStep`. It must receive the same parallel-replica
-- protection as `JoinStep`, because its probe side may otherwise choose `WithOrder` while a
-- remote replica chooses `Default`.
CREATE TABLE payloads (Payload String, Id String) ENGINE = Join(ANY, LEFT, Id);
INSERT INTO payloads SELECT concat('Payload ', toString(number)) AS Payload, toString(number) AS Id FROM numbers(100);

CREATE TABLE times (Time DateTime, Label String) ENGINE = MergeTree ORDER BY Time;
INSERT INTO times SELECT toDateTime('2024-01-01 00:00:00') + INTERVAL (number * 7) SECOND, toString(number) FROM numbers(1000);

SET optimize_read_in_order = 1;
SET query_plan_read_in_order_through_join = 1;
SET optimize_aggregation_in_order = 1;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0; -- Disable spilling as it doesn't support read-in-order optimization
SET enable_parallel_replicas = 0;
SET query_plan_join_swap_table = false;
SET query_plan_remove_unused_joins = 0; -- Reading through the join is what is tested, and two of the queries do not read `payloads`

-- Without parallel replicas: read_in_order_through_join should apply (InOrder for events table).
-- We sort the ReadType strings so the test is robust to plan reordering: `query_plan_top_k_through_join`
-- may push `Sort + Limit 3` below the join, which reduces the preserved-side row estimate to 3 and
-- causes the join order optimization to swap the join sides. The set of ReadType values is unchanged.
SELECT 'Without parallel replicas:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT events.Time, events.Id, payloads.Payload
    FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
    ORDER BY events.Time
    LIMIT 3
) WHERE explain LIKE '%ReadType%';

SELECT 'Without parallel replicas, full_sorting_merge join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0
) WHERE explain LIKE '%ReadType%';

SELECT 'Without parallel replicas, inequality join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time < times.Time AND events.Time > times.Time - 10
    SETTINGS join_algorithm = 'inequality', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0
) WHERE explain LIKE '%ReadType%';

SELECT 'Without parallel replicas, parallel_full_sorting_merge join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'parallel_full_sorting_merge', max_threads = 4, max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0
) WHERE explain LIKE '%ReadType%';

-- With parallel replicas: read_in_order_through_join must NOT apply (Default for events table)
-- to avoid coordination mode mismatch between initiator and remote replicas.
SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1, max_parallel_replicas = 2, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_local_plan = 1;

SELECT 'With parallel replicas, sorting through JOIN:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT events.Time, events.Id, payloads.Payload
    FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
    ORDER BY events.Time
    LIMIT 3
) WHERE explain LIKE '%ReadType%';

SELECT 'With parallel replicas, aggregation through JOIN:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT toStartOfHour(events.Time) AS t, count()
    FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
    GROUP BY t
    ORDER BY t
    LIMIT 3
) WHERE explain LIKE '%ReadType%';

SELECT 'With parallel replicas, distinct through JOIN:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT DISTINCT events.Time
    FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
    ORDER BY events.Time
    LIMIT 3
) WHERE explain LIKE '%ReadType%';

SELECT 'With parallel replicas, full_sorting_merge join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 0
) WHERE explain LIKE '%ReadType%';

SELECT 'With parallel replicas, inequality join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time < times.Time AND events.Time > times.Time - 10
    SETTINGS join_algorithm = 'inequality', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 0
) WHERE explain LIKE '%ReadType%';

SELECT 'With parallel replicas, parallel_full_sorting_merge join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'parallel_full_sorting_merge', max_threads = 4, max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 0
) WHERE explain LIKE '%ReadType%';

SELECT 'With plan-based parallel replicas, full_sorting_merge join:';
SELECT arraySort(groupArray(trim(explain))) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 1
) WHERE explain LIKE '%ReadType%';

SELECT 'With plan-based parallel replicas, the coordinated read is distributed:';
SELECT countIf(trim(explain) LIKE 'ReadFromParallelReplicas%') > 0 FROM (
    EXPLAIN actions = 1
    SELECT count() FROM events INNER JOIN times ON events.Time = times.Time
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 1
);

-- Also run the actual queries with failpoints to verify no coordination mode mismatch
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

SELECT events.Time, events.Id, payloads.Payload
FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
ORDER BY events.Time LIMIT 3
FORMAT Null;

SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

SELECT toStartOfHour(events.Time) AS t, count()
FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
GROUP BY t ORDER BY t LIMIT 3
FORMAT Null;

SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

SELECT DISTINCT events.Time
FROM events ANY LEFT JOIN payloads ON events.Id = payloads.Id
ORDER BY events.Time LIMIT 3
FORMAT Null;

SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

SELECT count() FROM events INNER JOIN times ON events.Time = times.Time SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, parallel_replicas_plan_based = 0;

SYSTEM DISABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

DROP TABLE events;
DROP TABLE payloads;
DROP TABLE times;

SELECT 'OK';
