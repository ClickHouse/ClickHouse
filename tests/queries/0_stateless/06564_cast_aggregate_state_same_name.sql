-- Tags: shard

-- `CAST` must not reuse the states of an `AggregateFunction` type with the same name but another function.
-- The queries are valid: once both sides of the read have one type, they must return a result instead of the exception,
-- see https://github.com/ClickHouse/ClickHouse/issues/148725.

DROP TABLE IF EXISTS b_alias;
DROP TABLE IF EXISTS d_alias;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS t_wide;

CREATE TABLE t_wide (a UInt32) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_alias (s String, a UInt8 ALIAS 1) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_wide VALUES (300);
INSERT INTO t_alias VALUES ('x'), ('y');
CREATE TABLE d_alias AS t_alias ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_alias);
CREATE TABLE b_alias AS d_alias ENGINE = Buffer(currentDatabase(), d_alias, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);

-- It was a logical error about the headers of a union.
SELECT max(a) FROM merge(currentDatabase(), '^(t_wide|b_alias)$') SETTINGS prefer_localhost_replica = 0; -- { serverError CANNOT_CONVERT_TYPE }
SELECT max(a) FROM merge(currentDatabase(), '^(t_wide|b_alias)$') SETTINGS prefer_localhost_replica = 1; -- { serverError CANNOT_CONVERT_TYPE }

-- It returned a result without an error, built from the states of the other function.
SELECT max(a), arraySort(groupArray(a)) FROM merge(currentDatabase(), '^(t_wide|d_alias)$') SETTINGS prefer_localhost_replica = 0; -- { serverError CANNOT_CONVERT_TYPE }

-- It was a wrong result: the maximum was 0 instead of 128.
WITH x AS id
SELECT groupArray(x), max(x), uniqExact(x)
FROM remote('127.0.0.{1,2}', view(SELECT 128 AS x)) AS t1
FULL JOIN (SELECT 2147483646 AS id) AS t2 USING (id)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0; -- { serverError CANNOT_CONVERT_TYPE }

-- It crashed the server.
WITH x AS id
SELECT uniqExact(x)
FROM remote('127.0.0.{1,2}', view(SELECT 1::UInt8 AS x)) AS t1
FULL JOIN (SELECT 1::UInt16 AS id) AS t2 USING (id)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0; -- { serverError CANNOT_CONVERT_TYPE }

-- The names of the two types do not show the difference, so the message has the types of the states too.
-- The names for `uniq` can differ in the state version, which is not the reason either.
WITH x AS id
SELECT max(x)
FROM remote('127.0.0.{1,2}', view(SELECT 128 AS x)) AS t1
FULL JOIN (SELECT 2147483646 AS id) AS t2 USING (id)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0, log_comment = '06564_message'; -- { serverError CANNOT_CONVERT_TYPE }

WITH x AS id
SELECT uniq(x)
FROM remote('127.0.0.{1,2}', view(SELECT 128 AS x)) AS t1
FULL JOIN (SELECT 2147483646 AS id) AS t2 USING (id)
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1, prefer_localhost_replica = 0, log_comment = '06564_message'; -- { serverError CANNOT_CONVERT_TYPE }

SYSTEM FLUSH LOGS query_log;
SELECT extract(exception, 'the source states are .*, the target states are \\w+\\([^()]+\\)') AS message
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND log_comment = '06564_message'
    AND is_initial_query AND exception_code != 0
ORDER BY message;

DROP TABLE b_alias;
DROP TABLE d_alias;
DROP TABLE t_alias;
DROP TABLE t_wide;
