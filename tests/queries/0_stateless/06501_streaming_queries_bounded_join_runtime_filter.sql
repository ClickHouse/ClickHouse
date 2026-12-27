-- Tags: no-parallel-replicas
-- A `STREAM BOUNDED` read on the probe side of a join applies the runtime filter in `PREWHERE`. When another condition
-- stays in `WHERE`, the read also outputs the result of the filter, which is not known until the build side is finished.

SET enable_streaming_queries = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash';

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build;

CREATE TABLE probe (id UInt64, s LowCardinality(String), k Nullable(UInt64), n UInt32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE build (id UInt64, s LowCardinality(String), k Nullable(UInt64)) ENGINE = MergeTree ORDER BY id;

INSERT INTO probe SELECT number, toString(number), number, number FROM numbers(10);
INSERT INTO build SELECT number, toString(number), NULL FROM numbers(2, 5) WHERE number % 2 = 0;

SELECT 'the read outputs the result of the runtime filter';
SELECT count() > 0 FROM (EXPLAIN actions = 1
    SELECT count() FROM probe STREAM BOUNDED INNER JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1)
WHERE explain ILIKE '%Output:%\_\_applyFilter%';

SELECT 'inner';
SELECT count() FROM probe STREAM BOUNDED INNER JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1;
SELECT count() FROM probe STREAM BOUNDED INNER JOIN build ON probe.id = build.id WHERE probe.n > 3 AND materialize(1) = 1;

SELECT 'left semi';
SELECT probe.id FROM probe LEFT SEMI JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1 ORDER BY ALL;
SELECT probe.id FROM probe STREAM BOUNDED LEFT SEMI JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1 ORDER BY ALL;

SELECT 'left anti';
SELECT probe.id FROM probe LEFT ANTI JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1 ORDER BY ALL;
SELECT probe.id FROM probe STREAM BOUNDED LEFT ANTI JOIN build ON probe.id = build.id WHERE probe.n > 3 AND 1 = 1 ORDER BY ALL;

SELECT 'low cardinality key';
SELECT count() FROM probe STREAM BOUNDED INNER JOIN build ON probe.s = build.s WHERE probe.n > 3 AND 1 = 1;

-- All keys of the build side are NULL, so the finished filter is empty and rejects every row.
SELECT 'empty filter';
SELECT count() FROM probe STREAM BOUNDED INNER JOIN build ON probe.k = build.k WHERE probe.n > 3 AND 1 = 1;

-- An empty filter in `WHERE` finishes the query before the probe side is read: only the 3 rows of the build side are.
-- A JIT-compiled condition is not folded to a constant, so compilation is off.
SELECT 'empty filter in WHERE';
SELECT count() FROM probe INNER JOIN build ON probe.k = build.k WHERE probe.n > 3
SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0, enable_join_runtime_filters_index_analysis = 0,
    compile_expressions = 0, log_comment = '06501_empty_filter_in_where';

SYSTEM FLUSH LOGS query_log;
SELECT read_rows FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = '06501_empty_filter_in_where';

DROP TABLE probe;
DROP TABLE build;
