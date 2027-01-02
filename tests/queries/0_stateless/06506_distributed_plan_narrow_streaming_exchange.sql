-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- The buckets of one shuffle must be read together. A `ConcatProcessor` over them reads one after
-- another, and the query never finishes.

DROP TABLE IF EXISTS t_narrow_exchange;
-- With statistics that do not count the distinct values, the plan has no shuffle.
CREATE TABLE t_narrow_exchange (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_narrow_exchange SELECT number FROM numbers(100000);

SET make_distributed_plan = 1, distributed_plan_force_exchange_kind = 'Streaming', distributed_plan_execute_locally = 0;
SET enable_parallel_replicas = 0, max_rows_to_group_by = 0, max_threads = 1, max_execution_time = 60;
-- One stream: a larger limit chains random pairs, and some of those pairings do not hang.
SET max_streams_for_union_step = 1, explain_query_plan_default = 'legacy';

SELECT '-- UNION ALL of two shuffles';
SELECT count(), sum(c) FROM
(
    SELECT k, count() AS c FROM t_narrow_exchange GROUP BY k
    UNION ALL
    SELECT k, count() AS c FROM t_narrow_exchange GROUP BY k
)
SETTINGS distributed_plan_fallback_to_local_execution = 0;

SELECT '-- merge: the child plan is distributed, and the read finishes';
SELECT count() > 0 FROM (EXPLAIN SELECT sum(k) FROM merge(currentDatabase(), '^t_narrow_exchange$')) WHERE explain LIKE '%GatherExchange%';
SELECT sum(k) FROM merge(currentDatabase(), '^t_narrow_exchange$');

DROP TABLE t_narrow_exchange;
