-- Tags: no-parallel
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time.

DROP WORKLOAD IF EXISTS 06495_wl;
DROP RESOURCE IF EXISTS 06495_cpu;
CREATE RESOURCE 06495_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 06495_wl SETTINGS max_concurrent_threads = 8;

-- The initiator is slower than the shard, so almost all of the 200 blocks are in the read buffer or in the socket
-- when it asks for them.
SELECT sum(sleepEachRow(0.00002)) FROM (SELECT number FROM remote('127.0.0.2', numbers(20000)))
SETTINGS workload = '06495_wl', max_block_size = 100, max_threads = 1, use_concurrency_control = 1, async_socket_for_remote = 0,
    network_compression_method = 'LZ4', use_hedged_requests = 1, log_queries = 1, log_comment = '06495_hedged';

SELECT sum(sleepEachRow(0.00002)) FROM (SELECT number FROM remote('127.0.0.2', numbers(20000)))
SETTINGS workload = '06495_wl', max_block_size = 100, max_threads = 1, use_concurrency_control = 1, async_socket_for_remote = 0,
    network_compression_method = 'LZ4', use_hedged_requests = 0, log_queries = 1, log_comment = '06495_not_hedged';

SYSTEM FLUSH LOGS query_log;

-- The initiator parks its CPU slot when it waits for the socket, not for every packet
SELECT log_comment, ProfileEvents['ConcurrencyControlParks'] BETWEEN 1 AND 99
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment IN ('06495_hedged', '06495_not_hedged')
    AND type = 'QueryFinish' AND is_initial_query
ORDER BY log_comment;

DROP WORKLOAD 06495_wl;
DROP RESOURCE 06495_cpu;
