-- Tags: no-fasttest, no-old-analyzer, no-parallel-replicas
-- no-fasttest: introspection functions are not available in the fast test build.
-- no-old-analyzer, no-parallel-replicas: the query plan cache engages only with the analyzer and without parallel replicas.
--
-- A column of type `AggregateFunction(flameGraph, ...)` gets into the headers of a cached plan, and deserializing
-- the type on a hit creates the aggregate function, which checks `allow_introspection_functions`. A query that
-- succeeds without the cache must succeed on every execution with it, so such a plan is not cached.

SET allow_introspection_functions = 1;
CREATE TABLE t_qpc_flamegraph_state (s AggregateFunction(flameGraph, Array(UInt64))) ENGINE = Memory;
INSERT INTO t_qpc_flamegraph_state SELECT flameGraphState([toUInt64(1)]);

SET allow_introspection_functions = 0;
SET allow_experimental_query_plan_cache = 1, enable_query_plan_cache = 1, log_comment = '06427_qpc_flamegraph_state';

SELECT count() FROM t_qpc_flamegraph_state;
SELECT count() FROM t_qpc_flamegraph_state;
SELECT count() FROM t_qpc_flamegraph_state;

SET log_comment = '';
SYSTEM FLUSH LOGS query_log;
SELECT count(), sum(ProfileEvents['QueryPlanCacheHits'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06427_qpc_flamegraph_state'
    AND query LIKE 'SELECT count() FROM t_qpc_flamegraph_state%';

DROP TABLE t_qpc_flamegraph_state;
