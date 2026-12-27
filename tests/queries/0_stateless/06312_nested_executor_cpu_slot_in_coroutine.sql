-- The external table of a `GLOBAL IN` is sent to each shard by a nested pipeline executor inside the coroutine of the
-- remote query. A large table fills the socket, so the coroutine suspends inside that executor and can be resumed
-- on another thread of the query.

SET async_query_sending_for_remote = 1, async_socket_for_remote = 1, prefer_localhost_replica = 0, max_threads = 4;

SELECT count() FROM remote('127.0.0.{2..9}', system.one)
WHERE sipHash64(toUInt64(dummy)) GLOBAL IN (SELECT sipHash64(number) FROM numbers(2000000))
SETTINGS use_hedged_requests = 0;

SELECT count() FROM remote('127.0.0.{2..9}', system.one)
WHERE sipHash64(toUInt64(dummy)) GLOBAL IN (SELECT sipHash64(number) FROM numbers(2000000))
SETTINGS use_hedged_requests = 1;
