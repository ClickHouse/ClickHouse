-- https://github.com/ClickHouse/ClickHouse/issues/146893
-- With offset-based parallel replicas a replica applies its offset to every table of the query it gets,
-- so a shard is read from several replicas only if the query reads one table.

DROP TABLE IF EXISTS t_offset_pr_main;
DROP TABLE IF EXISTS t_offset_pr_other;

CREATE TABLE t_offset_pr_main (k UInt32, id UInt32) ENGINE = MergeTree ORDER BY (k, intHash32(id)) SAMPLE BY intHash32(id);
INSERT INTO t_offset_pr_main SELECT number % 20, number FROM numbers(1000);

CREATE TABLE t_offset_pr_other (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_offset_pr_other VALUES (4), (5), (100);

SET enable_parallel_replicas = 1, max_parallel_replicas = 2, automatic_parallel_replicas_mode = 0,
    parallel_replicas_for_non_replicated_merge_tree = 1, prefer_localhost_replica = 0, use_hedged_requests = 0, log_queries = 1,
    parallel_replicas_mode = 'sampling_key';

SELECT 'IN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
WHERE k IN (SELECT k FROM t_offset_pr_other)
SETTINGS log_comment = 'offset_pr_in';

SELECT 'IN, one shard', count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_offset_pr_main)
WHERE k IN (SELECT k FROM t_offset_pr_other);

SELECT 'NOT IN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
WHERE k NOT IN (SELECT k FROM t_offset_pr_other);

SELECT 'INNER JOIN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main) AS l
INNER JOIN t_offset_pr_other AS r ON l.k = r.k
SETTINGS log_comment = 'offset_pr_inner_join';

SELECT 'LEFT JOIN, matched rows', countIf(r.k != 0) FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main) AS l
LEFT JOIN t_offset_pr_other AS r ON l.k = r.k;

-- The outer filter is added to the query that is sent to the shards.
SELECT 'outer IN', count() FROM (SELECT k FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main))
WHERE k IN (SELECT k FROM t_offset_pr_other);

SELECT 'IN inside view()', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', view(
    SELECT k FROM {CLICKHOUSE_DATABASE:Identifier}.t_offset_pr_main WHERE k IN (SELECT k FROM {CLICKHOUSE_DATABASE:Identifier}.t_offset_pr_other)));

-- Every replica gets the right table in full, but these joins do not return exactly the rows of the left table.
SELECT 'GLOBAL FULL JOIN, one shard, unmatched right rows', countIf(r.k = 100) FROM remote('127.0.0.{2|3}', currentDatabase(), t_offset_pr_main) AS l
GLOBAL FULL JOIN t_offset_pr_other AS r ON l.k = r.k;

SELECT 'GLOBAL ANY INNER JOIN, one shard', count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_offset_pr_main) AS l
GLOBAL ANY INNER JOIN t_offset_pr_other AS r ON l.k = r.k;

-- The key is a column of the main table only.
SELECT 'custom key, IN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
WHERE k IN (SELECT k FROM t_offset_pr_other)
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id';

SELECT 'custom key, GLOBAL IN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
WHERE k GLOBAL IN (SELECT arrayJoin([4, 5]))
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id';

-- These still use several replicas of a shard.
SELECT 'GLOBAL IN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
WHERE k GLOBAL IN (SELECT k FROM t_offset_pr_other)
SETTINGS log_comment = 'offset_pr_global_in';

SELECT 'GLOBAL INNER JOIN', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main) AS l
GLOBAL INNER JOIN t_offset_pr_other AS r ON l.k = r.k
SETTINGS log_comment = 'offset_pr_global_inner_join';

SELECT 'GLOBAL LEFT JOIN, matched rows', countIf(r.k != 0) FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main) AS l
GLOBAL LEFT JOIN t_offset_pr_other AS r ON l.k = r.k
SETTINGS log_comment = 'offset_pr_global_left_join';

SELECT 'one table', count() FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_main)
SETTINGS log_comment = 'offset_pr_one_table';

SYSTEM FLUSH LOGS query_log;

SELECT 'number of queries sent to the two shards';
SELECT initial.log_comment, count()
FROM system.query_log AS secondary
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
        AND log_comment IN ('offset_pr_in', 'offset_pr_inner_join', 'offset_pr_global_in', 'offset_pr_global_inner_join', 'offset_pr_global_left_join', 'offset_pr_one_table')
) AS initial ON secondary.initial_query_id = initial.query_id
WHERE secondary.event_date >= yesterday() AND NOT secondary.is_initial_query AND secondary.type = 'QueryFinish'
    AND secondary.query_kind = 'Select'
GROUP BY initial.log_comment
ORDER BY initial.log_comment
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_offset_pr_other;
DROP TABLE t_offset_pr_main;
