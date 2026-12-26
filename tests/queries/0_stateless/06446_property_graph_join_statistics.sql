SET enable_analyzer = 1;
SET enable_property_graph = 1;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
SET join_algorithm = 'parallel_hash';
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 1;
SET collect_hash_table_stats_during_joins = 1;
SET use_hash_table_stats_for_join_reordering = 1;
SET log_queries = 1;
SET log_queries_probability = 1;

DROP PROPERTY GRAPH IF EXISTS pgq_stats;
DROP TABLE IF EXISTS pgq_v;
DROP TABLE IF EXISTS pgq_e;
CREATE TABLE pgq_v (id UInt64) ENGINE = Memory;
CREATE TABLE pgq_e (src UInt64, dst UInt64) ENGINE = Memory;
INSERT INTO pgq_v SELECT number FROM numbers(100000);
INSERT INTO pgq_e SELECT number, intDiv(number, 10) FROM numbers(150000);
CREATE PROPERTY GRAPH pgq_stats VERTEX TABLES (pgq_v KEY (id))
    EDGE TABLES (pgq_e SOURCE KEY (src) REFERENCES pgq_v DESTINATION KEY (dst) REFERENCES pgq_v);

-- Warm the `SEMI` joins with the 100 qualifying paths.
SELECT count(), sum(x), sum(y) FROM GRAPH_TABLE(pgq_stats MATCH (a)-[e]->(b)-[f]->(c)
    WHERE a.id < 100 COLUMNS (a.id AS x, c.id AS y));

-- In this `ALL` join a runtime filter can reduce the build for `b` to just 10 vertices.
SELECT count(), sum(x), sum(y) FROM (
    SELECT a.id AS x, c.id AS y FROM pgq_v AS a
    ALL INNER JOIN pgq_e AS e ON a.id = e.src
    ALL INNER JOIN pgq_v AS b ON e.dst = b.id
    ALL INNER JOIN pgq_e AS f ON b.id = f.src
    ALL INNER JOIN pgq_v AS c ON f.dst = c.id
    WHERE a.id < 100);

-- Reusing that estimate would swap the `SEMI` join and build on all 100000 vertices.
SELECT count(), sum(x), sum(y) FROM GRAPH_TABLE(pgq_stats MATCH (a)-[e]->(b)-[f]->(c)
    WHERE a.id < 100 COLUMNS (a.id AS x, c.id AS y))
    SETTINGS log_comment = 'pgq_after_all_join';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['JoinBuildTableRowCount'] < 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = 'pgq_after_all_join' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP PROPERTY GRAPH pgq_stats;
DROP TABLE pgq_e;
DROP TABLE pgq_v;
