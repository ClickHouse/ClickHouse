-- Tags: shard

-- `formatRow` and a named `tuple` take names from their arguments. Every read of a remote table below is followed by the
-- same read of the local table, so the two values must agree.

DROP TABLE IF EXISTS t_06037;
DROP TABLE IF EXISTS d_06037;
DROP TABLE IF EXISTS u_06037;
DROP TABLE IF EXISTS du_06037;
DROP TABLE IF EXISTS tv_06037;
DROP TABLE IF EXISTS dv_06037;
DROP TABLE IF EXISTS m_06037;
DROP TABLE IF EXISTS dm_06037;

CREATE TABLE t_06037 (k UInt32, n UInt8, arr Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06037 VALUES (1, 1, [5]);
CREATE TABLE d_06037 AS t_06037 ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_06037);

CREATE TABLE u_06037 (k UInt32, n UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO u_06037 VALUES (1, 2), (2, 1), (3, 3);
CREATE TABLE du_06037 AS u_06037 ENGINE = Distributed(test_shard_localhost, currentDatabase(), u_06037);

CREATE TABLE tv_06037 (k UInt32, v Variant(UInt8, String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO tv_06037 VALUES (1, 1::UInt8);
CREATE TABLE dv_06037 AS tv_06037 ENGINE = Distributed(test_shard_localhost, currentDatabase(), tv_06037);

CREATE TABLE m_06037 (Id UInt32, N UInt32) ENGINE = MergeTree ORDER BY Id;
INSERT INTO m_06037 VALUES (1, 7);
CREATE TABLE dm_06037 AS m_06037 ENGINE = Distributed(test_shard_localhost, currentDatabase(), m_06037);

SELECT '-- argument alias';
SELECT formatRowNoNewline('TSKV', n AS x) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x) FROM d_06037 SETTINGS prefer_localhost_replica = 1;
SELECT formatRowNoNewline('TSKV', n AS x) FROM t_06037;
-- The query condition cache could give the remote read the result of the local one.
SELECT k FROM d_06037 WHERE formatRowNoNewline('TSKV', n AS x) = 'x=1' SETTINGS prefer_localhost_replica = 0, use_query_condition_cache = 0;
SELECT k FROM d_06037 WHERE formatRowNoNewline('TSKV', n AS x) = 'x=1' SETTINGS prefer_localhost_replica = 1, use_query_condition_cache = 0;
SELECT k FROM t_06037 WHERE formatRowNoNewline('TSKV', n AS x) = 'x=1' SETTINGS use_query_condition_cache = 0;
SELECT formatRowNoNewline('JSONEachRow', n AS x, k AS y) FROM remote('127.0.0.{1,2}', currentDatabase(), t_06037);
SELECT formatRowNoNewline('JSONEachRow', n AS x, k AS y) FROM t_06037;
SELECT formatRowNoNewline('TSKV', v AS x) FROM dv_06037 SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', v AS x) FROM tv_06037;
SELECT formatRowNoNewline('TSKV', n AS x) FROM d_06037 SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x), arrayMap(x -> x + 1, [1]) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x), arrayMap(x -> x + 1, [1]) FROM t_06037;
SELECT formatRowNoNewline('TSKV', n AS x), arrayMap(x -> arrayMap(y -> x + y, [1]), [1]) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x), arrayMap(x -> arrayMap(y -> x + y, [1]), [1]) FROM t_06037;
SELECT formatRowNoNewline('TSKV', n AS k) FROM d_06037 WHERE n IN (SELECT k FROM u_06037) SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS k) FROM t_06037 WHERE n IN (SELECT k FROM u_06037);

SELECT '-- names without an alias';
SELECT n + 1 AS y, formatRowNoNewline('TSKV', y) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT n + 1 AS y, formatRowNoNewline('TSKV', y) FROM t_06037;
SELECT formatRowNoNewline('TSKV', a) FROM d_06037 ARRAY JOIN arr AS a SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', a) FROM t_06037 ARRAY JOIN arr AS a;
SELECT formatRowNoNewline('TSKV', n AS x) AS f, count() FROM d_06037 GROUP BY f SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x) AS f, count() FROM t_06037 GROUP BY f;
SELECT formatRowNoNewline('TSKV', b.n) FROM d_06037 AS a JOIN t_06037 AS b ON a.k = b.k SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', b.n) FROM t_06037 AS a JOIN t_06037 AS b ON a.k = b.k;
SELECT count() FROM d_06037 AS a JOIN t_06037 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', b.n) = 'b.n=1'
SETTINGS prefer_localhost_replica = 0, use_query_condition_cache = 0;
SELECT count() FROM t_06037 AS a JOIN t_06037 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', b.n) = 'b.n=1' SETTINGS use_query_condition_cache = 0;

SELECT '-- parallel replicas';
SELECT k FROM t_06037 WHERE formatRowNoNewline('TSKV', n AS x) = 'x=1'
SETTINGS enable_parallel_replicas = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0,
    use_query_condition_cache = 0;
SELECT formatRowNoNewline('TSKV', n AS x) FROM t_06037
SETTINGS enable_parallel_replicas = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0;
SELECT formatRowNoNewline('TSKV', n AS x) FROM cluster(test_cluster_one_shard_three_replicas_localhost, currentDatabase(), t_06037)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_mode = 'custom_key_sampling',
    parallel_replicas_custom_key = 'k', automatic_parallel_replicas_mode = 0, prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', n AS x) FROM t_06037;

SELECT '-- named tuple';
SET enable_named_columns_in_function_tuple = 1;
SELECT toJSONString(tuple(number + 1 AS v)) FROM remote('127.0.0.2', numbers(1));
SELECT toJSONString(tuple(number + 1 AS v)) FROM numbers(1);
SELECT JSONExtractUInt(toJSONString(tuple(number + 1 AS v)), 'v') FROM remote('127.0.0.2', numbers(1));
SELECT JSONExtractUInt(toJSONString(tuple(number + 1 AS v)), 'v') FROM numbers(1);
SELECT toJSONString(tuple(number AS v)) FROM remote('127.0.0.2', numbers(1));
SELECT toJSONString(tuple(number AS v)) FROM numbers(1);
SELECT tupleElement(tuple(number + 1 AS v), 'v') FROM remote('127.0.0.2', numbers(1));
SELECT tupleElement(tuple(number + 1 AS v), 'v') FROM numbers(1);
SELECT toJSONString(tuple(number + 1 AS v)) AS x FROM remote('127.0.0.2', numbers(2)) ORDER BY 1;
SELECT toJSONString(tuple(number + 1 AS v)) AS x FROM numbers(2) ORDER BY 1;
SELECT toJSONString(tuple(n + 1 AS v)) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT toJSONString(tuple(n + 1 AS v)) FROM t_06037;
SELECT tuple(k AS a, n) AS x, toJSONString(x) FROM du_06037 WHERE k = 1 SETTINGS prefer_localhost_replica = 0;
SELECT tuple(k AS a, n) AS x, toJSONString(x) FROM u_06037 WHERE k = 1;
-- The tuple is cast to the type with the local names: if only some of them matched, the other elements would become 0.
SELECT tuple(k AS a, n AS b), tuple(k AS a, n + 1 AS b) FROM du_06037 WHERE k = 1 SETTINGS prefer_localhost_replica = 0;
SELECT tuple(k AS a, n AS b), tuple(k AS a, n + 1 AS b) FROM u_06037 WHERE k = 1;
SELECT tuple(l.k AS a, l.n AS b), r.b FROM du_06037 AS l JOIN (SELECT 1 AS k, 7 AS b) AS r ON l.k = r.k SETTINGS prefer_localhost_replica = 0;
SELECT tuple(l.k AS a, l.n AS b), r.b FROM u_06037 AS l JOIN (SELECT 1 AS k, 7 AS b) AS r ON l.k = r.k;
SET enable_named_columns_in_function_tuple = 0;

-- A name that the remote server would bind to something else is not written, so these queries do not fail.
SELECT '-- conflicting names';
SELECT formatRowNoNewline('TSKV', n) AS n FROM d_06037 SETTINGS prefer_localhost_replica = 0 FORMAT Null;
SELECT n, formatRowNoNewline('TSKV', k AS n) FROM d_06037 SETTINGS prefer_column_name_to_alias = 1, prefer_localhost_replica = 0 FORMAT Null;
SELECT formatRowNoNewline('TSKV', k) FROM du_06037 AS a RIGHT JOIN u_06037 AS b USING (k)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0 FORMAT Null;
SELECT formatRowNoNewline('TSKV', k, b.n) FROM du_06037 AS a JOIN u_06037 AS b USING (k) ORDER BY 1
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', k, b.n) FROM u_06037 AS a JOIN u_06037 AS b USING (k) ORDER BY 1
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;
SELECT arrayMap(n -> arrayMap(y -> (length(formatRowNoNewline('TSKV', COLUMNS('^n$'))) > 0) + n + y, [1]), [10]) FROM d_06037 SETTINGS prefer_localhost_replica = 0;
SELECT arrayMap(n -> arrayMap(y -> (length(formatRowNoNewline('TSKV', COLUMNS('^n$'))) > 0) + n + y, [1]), [10]) FROM t_06037;
SELECT length(formatRowNoNewline('TSKV', toString(k) AS n)) > 0 FROM cluster(test_cluster_one_shard_three_replicas_localhost, currentDatabase(), t_06037)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_mode = 'custom_key_sampling',
    parallel_replicas_custom_key = 'n', automatic_parallel_replicas_mode = 0, prefer_localhost_replica = 0, serialize_query_plan = 0, log_comment = '06037_custom_key';
SELECT x, length(f) > 0 FROM (SELECT d.n + 1 AS x, any(formatRowNoNewline('TSKV', toString(k) AS n)) AS f
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_06037) AS d GROUP BY x) WHERE x = 2 SETTINGS serialize_query_plan = 0, log_comment = '06037_pushed_filter';
SELECT x, length(f) > 0 FROM (SELECT d.n + 1 AS x, any(formatRowNoNewline('TSKV', toString(k) AS n)) AS f
    FROM t_06037 AS d GROUP BY x) WHERE x = 2;
-- The replicas received the late filters: the custom key, and `WHERE x = 2` pushed down as `HAVING`.
SYSTEM FLUSH LOGS query_log;
SELECT count() > 0 FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND query LIKE '%positiveModulo(`n`, 3)%'
    AND initial_query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish'
        AND is_initial_query AND current_database = currentDatabase() AND log_comment = '06037_custom_key');
SELECT count() > 0 FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND query LIKE '%HAVING%'
    AND initial_query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish'
        AND is_initial_query AND current_database = currentDatabase() AND log_comment = '06037_pushed_filter');

SELECT '-- names that differ only in case';
SET enable_named_columns_in_function_tuple = 1;
SELECT formatRowNoNewline('TSKV', Id AS id, N AS n), toJSONString(tuple(Id AS id, N)) FROM dm_06037 SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', Id AS id, N AS n), toJSONString(tuple(Id AS id, N)) FROM m_06037;
SET enable_case_insensitive_syntax = 1;
SELECT tuple(id AS a, n) AS x, toJSONString(x) FROM dm_06037 SETTINGS prefer_localhost_replica = 0;
SELECT tuple(id AS a, n) AS x, toJSONString(x) FROM m_06037;
-- The remote server lower-cases every name, so it cannot return the name `N` and gets no names for this tuple.
SELECT tuple(id AS a, COLUMNS('^N$')) FROM dm_06037 SETTINGS prefer_localhost_replica = 0;
SELECT tuple(id AS a, COLUMNS('^N$')) FROM m_06037;
SELECT t FROM dm_06037 AS r JOIN m_06037 AS l USING (n)
    JOIN (SELECT Id AS i, tuple(Id AS a, N AS n) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 0) AS s ON r.id = s.i SETTINGS prefer_localhost_replica = 0;
SELECT t FROM m_06037 AS r JOIN m_06037 AS l USING (n)
    JOIN (SELECT Id AS i, tuple(Id AS a, N AS n) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 0) AS s ON r.id = s.i;
SELECT x, length(f) > 0 FROM (SELECT d.n + 1 AS x, any(formatRowNoNewline('TSKV', toString(id) AS n)) AS f
    FROM remote('127.0.0.{1,2}', currentDatabase(), m_06037) AS d GROUP BY x) WHERE x = 8 SETTINGS serialize_query_plan = 0;
SELECT x, length(f) > 0 FROM (SELECT d.n + 1 AS x, any(formatRowNoNewline('TSKV', toString(id) AS n)) AS f
    FROM m_06037 AS d GROUP BY x) WHERE x = 8;
SELECT arrayMap(n -> arrayMap(y -> (length(formatRowNoNewline('TSKV', COLUMNS('^N$'))) > 0) + n + y, [1]), [10]) FROM dm_06037 SETTINGS prefer_localhost_replica = 0;
SELECT arrayMap(n -> arrayMap(y -> (length(formatRowNoNewline('TSKV', COLUMNS('^N$'))) > 0) + n + y, [1]), [10]) FROM m_06037;
SET enable_case_insensitive_syntax = 0;
SELECT t FROM dm_06037 AS r JOIN (SELECT id AS i, tuple(id AS a, COLUMNS('^N$')) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 1) AS s ON r.Id = s.i SETTINGS prefer_localhost_replica = 0;
SELECT t FROM m_06037 AS r JOIN (SELECT id AS i, tuple(id AS a, COLUMNS('^N$')) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 1) AS s ON r.Id = s.i;
SELECT formatRowNoNewline('TSKV', r.Id AS n), r.N, t FROM dm_06037 AS r JOIN (SELECT id AS i, tuple(id AS a) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 1) AS s ON r.Id = s.i SETTINGS prefer_localhost_replica = 0;
SELECT formatRowNoNewline('TSKV', r.Id AS n), r.N, t FROM m_06037 AS r JOIN (SELECT id AS i, tuple(id AS a) AS t FROM m_06037 SETTINGS enable_case_insensitive_syntax = 1) AS s ON r.Id = s.i;

DROP TABLE dm_06037;
DROP TABLE m_06037;
DROP TABLE d_06037;
DROP TABLE t_06037;
DROP TABLE du_06037;
DROP TABLE u_06037;
DROP TABLE dv_06037;
DROP TABLE tv_06037;
