-- Tags: no-parallel
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

DROP TABLE IF EXISTS mv_06493;
DROP TABLE IF EXISTS src_06493;
DROP TABLE IF EXISTS keys_06493;
DROP WORKLOAD IF EXISTS 06493_one;
DROP WORKLOAD IF EXISTS 06493_all;
DROP RESOURCE IF EXISTS 06493_cpu;

CREATE RESOURCE 06493_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 06493_all;
CREATE WORKLOAD 06493_one IN 06493_all SETTINGS max_concurrent_threads = 1;

CREATE TABLE keys_06493 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO keys_06493 SELECT number FROM numbers(1000);
CREATE TABLE src_06493 (x UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_06493 ENGINE = Memory AS SELECT x FROM src_06493 WHERE x IN
    (SELECT k FROM keys_06493 WHERE k IN (SELECT sipHash64(number) % 100 FROM numbers_mt(10000000)));

-- The index analysis of `keys_06493` builds the set of the inner `IN` on other threads, in the workload whose only CPU slot
-- the thread of this insert holds
INSERT INTO src_06493 SETTINGS workload = '06493_one', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1,
    use_async_executor_for_materialized_views = 0, max_execution_time = 60
SELECT number FROM numbers(1000);

INSERT INTO src_06493 SETTINGS workload = '06493_one', max_threads = 4, max_insert_threads = 1, use_concurrency_control = 1,
    use_async_executor_for_materialized_views = 0, max_execution_time = 60
SELECT number FROM numbers(1000);

SELECT count(), uniqExact(x) FROM mv_06493;

DROP TABLE mv_06493;
DROP TABLE src_06493;
DROP TABLE keys_06493;
DROP WORKLOAD 06493_one;
DROP WORKLOAD 06493_all;
DROP RESOURCE 06493_cpu;
