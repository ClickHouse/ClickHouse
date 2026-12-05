-- Tags: no-parallel, no-fasttest, no-parallel-replicas
-- Tag no-parallel: Uses a global failpoint and clears the query result cache
-- Tag no-fasttest: Uses a global failpoint, so it must run alone, and tests that run alone are kept out of the fast test
-- Tag no-parallel-replicas: Subquery results are not cached in plans built for plan-based parallel replicas

-- An exception thrown by the query result cache transform itself (e.g. `MEMORY_LIMIT_EXCEEDED` while buffering a chunk)
-- must not leave a partial result in the cache, neither for a top-level query nor for a subquery.

SET enable_analyzer = 1;
SET query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;

SYSTEM DROP QUERY CACHE;

SYSTEM ENABLE FAILPOINT query_result_cache_buffer_fail;
SELECT number FROM numbers(10) SETTINGS use_query_cache = 1 FORMAT Null; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT query_result_cache_buffer_fail;
SELECT count() FROM system.query_cache;

SYSTEM ENABLE FAILPOINT query_result_cache_buffer_fail;
SELECT * FROM (SELECT sum(number) FROM numbers(100) SETTINGS use_query_cache = 1) FORMAT Null; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT query_result_cache_buffer_fail;
SELECT count() FROM system.query_cache;

-- Without the failure the subquery is cached as usual, and a later run reads the complete result.
SELECT * FROM (SELECT sum(number) FROM numbers(100) SETTINGS use_query_cache = 1);
SELECT count() FROM system.query_cache;
SELECT * FROM (SELECT sum(number) FROM numbers(100) SETTINGS use_query_cache = 1);

SYSTEM DROP QUERY CACHE;
