-- Tags: no-parallel
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time.

DROP WORKLOAD IF EXISTS 05406_sync_remote_wl;
DROP RESOURCE IF EXISTS 05406_sync_remote_cpu;
CREATE RESOURCE 05406_sync_remote_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 05406_sync_remote_wl SETTINGS max_concurrent_threads = 1;

-- The shard runs on this server under the same workload. While the initiator reads its result synchronously,
-- it must give the only slot back.
SELECT number % 10 AS k, count() FROM remote('127.0.0.2', numbers(20000000)) GROUP BY k ORDER BY k
SETTINGS workload = '05406_sync_remote_wl', max_threads = 1, use_concurrency_control = 1, async_socket_for_remote = 0,
         use_hedged_requests = 1, max_execution_time = 60;

SELECT number % 10 AS k, count() FROM remote('127.0.0.2', numbers(20000000)) GROUP BY k ORDER BY k
SETTINGS workload = '05406_sync_remote_wl', max_threads = 1, use_concurrency_control = 1, async_socket_for_remote = 0,
         use_hedged_requests = 0, max_execution_time = 60;

-- The shard returns several blocks, and each of them costs it more than one CPU quantum, so it needs the slot again
-- after the initiator has received the first rows. `interactive_delay` stops the progress packets: they would wake the
-- initiator, and it would slowly use up its slot.
SELECT count(), sum(number)
FROM (SELECT number FROM remote('127.0.0.2', numbers(4000)) WHERE NOT ignore(arrayMap(i -> sipHash64(number, i), range(4000))))
SETTINGS workload = '05406_sync_remote_wl', max_block_size = 1000, max_threads = 1, use_concurrency_control = 1,
         async_socket_for_remote = 0, use_hedged_requests = 1, interactive_delay = 1000000000, max_execution_time = 60;

SELECT count(), sum(number)
FROM (SELECT number FROM remote('127.0.0.2', numbers(4000)) WHERE NOT ignore(arrayMap(i -> sipHash64(number, i), range(4000))))
SETTINGS workload = '05406_sync_remote_wl', max_block_size = 1000, max_threads = 1, use_concurrency_control = 1,
         async_socket_for_remote = 0, use_hedged_requests = 0, interactive_delay = 1000000000, max_execution_time = 60;

-- A receive timeout that is too large for a deadline on the monotonic clock does not end the first parked wait.
SELECT count(), sum(number)
FROM (SELECT number FROM remote('127.0.0.2', numbers(3000)) WHERE NOT ignore(arrayMap(i -> sipHash64(number, i), range(1000))))
SETTINGS workload = '05406_sync_remote_wl', max_block_size = 1000, max_threads = 1, use_concurrency_control = 1,
         async_socket_for_remote = 0, use_hedged_requests = 0, receive_timeout = 10000000000, max_execution_time = 60;

-- One shard, read from two replicas: the initiator waits for either of them. The filter makes the first block cost
-- the replicas more than one CPU quantum.
DROP TABLE IF EXISTS t_sampled;
CREATE TABLE t_sampled (x UInt64) ENGINE = MergeTree ORDER BY intHash32(x) SAMPLE BY intHash32(x);
INSERT INTO t_sampled SELECT number FROM numbers(200000);

SELECT count(), sum(x)
FROM (SELECT x FROM remote('127.0.0.{2|3}', currentDatabase(), t_sampled) WHERE NOT ignore(arrayMap(i -> sipHash64(x, i), range(30))))
SETTINGS workload = '05406_sync_remote_wl', max_threads = 1, use_concurrency_control = 1, async_socket_for_remote = 0,
         use_hedged_requests = 0, max_execution_time = 60, max_parallel_replicas = 2, enable_parallel_replicas = 1,
         automatic_parallel_replicas_mode = 0, parallel_replicas_mode = 'sampling_key',
         parallel_replicas_for_non_replicated_merge_tree = 1;

DROP TABLE t_sampled;
DROP WORKLOAD 05406_sync_remote_wl;
DROP RESOURCE 05406_sync_remote_cpu;
