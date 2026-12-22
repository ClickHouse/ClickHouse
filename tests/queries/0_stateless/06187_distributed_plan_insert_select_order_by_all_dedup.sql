-- Tags: zookeeper
-- An INSERT ... SELECT ... ORDER BY ALL that runs as a distributed plan is deduplicated.
-- `distributed_plan_fallback_to_local_execution = 0` makes an insert whose SELECT cannot be distributed fail
-- instead of running locally.

DROP TABLE IF EXISTS t_dp_dedup;
DROP TABLE IF EXISTS t_dp_dedup_rep;
DROP TABLE IF EXISTS t_dp_dedup_persisted;

CREATE TABLE t_dp_dedup (a UInt64, b String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 100;
CREATE TABLE t_dp_dedup_rep (a UInt64, b String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_dp_dedup_rep', 'r1') ORDER BY tuple();
CREATE TABLE t_dp_dedup_persisted (a UInt64, b String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 100;

SET async_insert = 0, deduplicate_insert = 'enable', deduplicate_insert_select = 'enable_when_possible';

SELECT 'distributes', count() > 0
FROM (
    EXPLAIN PIPELINE SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1
)
WHERE explain LIKE '%ReadFromDistributedPlanSource%';

INSERT INTO t_dp_dedup SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;
INSERT INTO t_dp_dedup SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;
SELECT 'local', count() FROM t_dp_dedup;

-- Tasks on the stateless workers of the test config.
INSERT INTO t_dp_dedup_rep SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0;
INSERT INTO t_dp_dedup_rep SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0;
SELECT 'workers', count() FROM t_dp_dedup_rep;

-- force_enable accepts the sorted SELECT and deduplicates against the first insert.
INSERT INTO t_dp_dedup SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1,
    deduplicate_insert_select = 'force_enable';
SELECT 'force_enable', count() FROM t_dp_dedup;

-- The persisted result exchange is one stream as well.
INSERT INTO t_dp_dedup_persisted SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1,
    distributed_plan_force_exchange_kind = 'Persisted';
INSERT INTO t_dp_dedup_persisted SELECT number, toString(number) FROM numbers(10) ORDER BY ALL
    SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1,
    distributed_plan_force_exchange_kind = 'Persisted';
SELECT 'persisted', count() FROM t_dp_dedup_persisted;

DROP TABLE t_dp_dedup;
DROP TABLE t_dp_dedup_rep;
DROP TABLE t_dp_dedup_persisted;
