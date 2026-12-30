-- Tags: distributed

-- The outer WHERE is pushed into the query sent to a shard only if it is evaluated there with the settings
-- it was built with. A subquery, view or CTE whose own SETTINGS change a value keeps the filter on the initiator.
-- '20260102' is 2026-01-02 with cast_string_to_date_time_mode = 'best_effort' and the Unix time 20260102
-- (1970-08-23 11:48:22) with 'basic', so evaluating the outer filter with the inner settings drops row 1.

SET session_timezone = 'UTC', cast_string_to_date_time_mode = 'best_effort';
-- Index analysis reads the constant on its own, ignoring cast_string_to_date_time_mode
-- (https://github.com/ClickHouse/ClickHouse/issues/120113): keep it out of the counts.
SET use_statistics_for_part_pruning = 0, use_skip_indexes = 0;
-- Both shards get the query text over the network (no serialized plan) and evaluate what is pushed into it.
SET prefer_localhost_replica = 0, serialize_query_plan = 0;

DROP VIEW IF EXISTS v_definer;
DROP VIEW IF EXISTS v;
DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS dist_one;
DROP TABLE IF EXISTS t;

CREATE TABLE t (id UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, '1970-08-23 11:48:22'), (2, '2026-01-02 00:00:00');
CREATE TABLE dist AS t ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t);
CREATE TABLE dist_one AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
CREATE VIEW v AS SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic';
CREATE VIEW v_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM dist_one;
CREATE TABLE t_src AS t;
CREATE MATERIALIZED VIEW mv TO dist DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM t_src;

SELECT 'remote subquery', count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t) SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

SELECT 'distributed subquery', count()
FROM (SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

SELECT 'view', count() FROM v WHERE d < '20260102';

WITH x AS (SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic')
SELECT 'cte', count() FROM x WHERE d < '20260102';

-- A CTE defined above the clause that changes a value is read with the settings of its definition.
WITH x AS (SELECT * FROM dist)
SELECT 'cte read below a change', count()
FROM (SELECT * FROM x WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort')
SETTINGS cast_string_to_date_time_mode = 'basic';

WITH x AS (SELECT * FROM (SELECT * FROM dist) UNION ALL SELECT * FROM dist)
SELECT 'cte union read below a change', count()
FROM (SELECT * FROM x WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort')
SETTINGS cast_string_to_date_time_mode = 'basic';

SELECT 'middle scope', count()
FROM (SELECT * FROM (SELECT * FROM dist) SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

SELECT 'union operand', count()
FROM (SELECT * FROM dist UNION ALL (SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic'))
WHERE d < '20260102';

SELECT 'union trailing', count()
FROM (SELECT * FROM dist UNION ALL SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

SELECT 'join side', count()
FROM (SELECT * FROM dist SETTINGS cast_string_to_date_time_mode = 'basic') AS a
INNER JOIN t AS b ON a.id = b.id
WHERE a.d < '20260102';

-- A SQL SECURITY DEFINER view read by its definer plans its body with a context of its own.
SELECT 'definer view', count()
FROM (SELECT * FROM v_definer SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

SELECT 'definer materialized view', count()
FROM (SELECT * FROM mv SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102';

-- A nested clause that only turns the push-down on is honored, unless an enclosing scope changed a value.
SELECT 'gate only', count()
FROM (SELECT * FROM dist SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1)
WHERE d < '20260102'
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 0, log_comment = '06004_gate_only';

SELECT 'gate only below a change', count()
FROM (SELECT * FROM (SELECT * FROM dist SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1)
      SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102'
SETTINGS log_comment = '06004_gate_only_below_change';

SELECT 'gate off below a change', count()
FROM (SELECT * FROM (SELECT * FROM dist SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1)
      SETTINGS cast_string_to_date_time_mode = 'basic', allow_push_predicate_ast_for_distributed_subqueries = 0)
WHERE d < '20260102';

-- The push-down is kept when no nested clause changes a value: a top-level clause, or a nested one that
-- repeats the value of the enclosing scope.
SELECT 'kept top', count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t))
WHERE d < '20260102'
SETTINGS log_comment = '06004_kept_top';

SELECT 'kept same value', count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t) SETTINGS cast_string_to_date_time_mode = 'best_effort')
WHERE d < '20260102'
SETTINGS log_comment = '06004_kept_same_value';

SELECT 'refused', count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t) SETTINGS cast_string_to_date_time_mode = 'basic')
WHERE d < '20260102'
SETTINGS log_comment = '06004_refused';

SYSTEM FLUSH LOGS query_log;

-- How many shard queries carry the outer filter.
SELECT log_comment, countIf(query ILIKE '%less(%')
FROM system.query_log
WHERE type = 'QueryFinish' AND NOT is_initial_query
    AND initial_query_id IN (
        SELECT query_id
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
            AND log_comment IN ('06004_gate_only', '06004_gate_only_below_change', '06004_kept_top', '06004_kept_same_value', '06004_refused'))
GROUP BY log_comment
ORDER BY log_comment;

DROP VIEW v_definer;
DROP VIEW v;
DROP TABLE mv;
DROP TABLE t_src;
DROP TABLE dist;
DROP TABLE dist_one;
DROP TABLE t;
