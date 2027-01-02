-- Tags: shard
-- The result of a remote server can depend on the aliases of a positional argument. Then they are sent to it.

SET enable_positional_arguments = 1, serialize_query_plan = 0;

SELECT 'JOIN USING';
-- The remote server finds the key `number` among the nested aliases, as the local one does.
SELECT abs(l.number + 10 AS number) FROM remote('127.0.0.{2,3}', numbers(2)) AS l JOIN (SELECT 11 AS number) AS r USING (number) ORDER BY 1
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;
SELECT abs(l.number + 10 AS number) AS x FROM remote('127.0.0.{2,3}', numbers(2)) AS l JOIN (SELECT 11 AS number) AS r USING (number) ORDER BY 1
SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'formatRow';
SELECT formatRowNoNewline('TSKV', number + 1 AS a), count() FROM remote('127.0.0.{2,3}', numbers(2)) GROUP BY 1 ORDER BY 1;
SELECT trimRight(formatRow('TSKV', number + 1 AS a), '\n'), count() FROM remote('127.0.0.{2,3}', numbers(2)) GROUP BY 1 ORDER BY 1;
SELECT abs(number + 1 AS a) AS x FROM remote('127.0.0.2', numbers(1)) WHERE formatRowNoNewline('TSKV', number + 2 AS b) = 'b=2' ORDER BY 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

DROP TABLE IF EXISTS t;
CREATE TABLE t (n UInt64, s String ALIAS formatRowNoNewline('TSKV', n + 1 AS b)) ENGINE = Memory;
INSERT INTO t VALUES (0);
SELECT s FROM remote('127.0.0.{2,3}', currentDatabase(), t) GROUP BY 1;
SELECT abs(n + 1 AS a) AS x FROM remote('127.0.0.2', currentDatabase(), t) ORDER BY 1;
DROP TABLE t;

SELECT 'tuple';
SELECT toJSONString(tuple(number + 1 AS a)) FROM remote('127.0.0.{2,3}', numbers(1)) ORDER BY 1 SETTINGS enable_named_columns_in_function_tuple = 1;
SELECT abs(number + 1 AS a) AS x, toJSONString(tuple(number + 2 AS b)) FROM remote('127.0.0.2', numbers(1)) ORDER BY 1 SETTINGS enable_named_columns_in_function_tuple = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT abs(number + 1 AS a) AS x, toJSONString(tuple(number + 2 AS b)) FROM remote('127.0.0.2', numbers(1)) ORDER BY 1 SETTINGS enable_named_columns_in_function_tuple = 0;
