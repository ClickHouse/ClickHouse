-- `if` with a constant condition and aggregate functions in both arguments is replaced by the chosen argument only if
-- the query is the same without the other argument. The other argument can be the only reader of a column, and then
-- the column is not calculated at all: it is removed from a subquery when a shard analyzes the query, and it is not
-- asked from a view. A query without its last aggregate function treats the constant keys of GROUP BY in another way
-- (https://github.com/ClickHouse/ClickHouse/issues/141194), so the result would not be the one with the argument.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_if_reader;
DROP TABLE IF EXISTS t_if_reader_memory;
DROP VIEW IF EXISTS v_if_reader;

CREATE TABLE t_if_reader (k UInt32, x UInt16, y UInt16) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_if_reader SELECT number, number % 10, number % 7 FROM numbers(1000);
CREATE TABLE t_if_reader_memory (k UInt32, x UInt16, y UInt16) ENGINE = Memory;
INSERT INTO t_if_reader_memory SELECT number, number % 10, number % 7 FROM numbers(1000);
CREATE VIEW v_if_reader AS SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ());

SELECT 'The last aggregate function of a subquery: a shard builds the same set as the initiator';
SELECT countIf(dummy IN (SELECT if(1, sum(k), sum(c)) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ()))))
FROM system.one;
SELECT countIf(dummy IN (SELECT if(1, sum(k), sum(c)) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ()))))
FROM remote('127.0.0.1', system.one);
SELECT countIf(dummy IN (SELECT if(1, sum(k), sum(c)) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ()))))
FROM remote('127.0.0.{1,2}', system.one);
SELECT count() FROM remote('127.0.0.{1,2}', system.one)
WHERE dummy IN (SELECT multiIf(1, sum(k), sum(c)) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ())));

SELECT 'The last aggregate function of a view';
SELECT if(1, sum(k), sum(c)), sum(k), sum(c) FROM v_if_reader;
SELECT if(1, sum(k), sum(c)) FROM v_if_reader;
SELECT if(1, sum(k), sum(c)) FROM remote('127.0.0.{1,2}', currentDatabase(), v_if_reader);
SELECT if(1, sum(k), sum(c)) FROM merge(currentDatabase(), '^v_if_reader$');

SELECT 'The function remains: an aggregate function of a subquery, also through another subquery';
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(k), sum(c)) FROM (SELECT x AS k, count() AS c FROM t_if_reader GROUP BY x));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(k), sum(d)) FROM (SELECT k, c + 1 AS d FROM (SELECT x AS k, count() AS c FROM t_if_reader GROUP BY x)));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT sum(k) FROM (SELECT x AS k, count() AS c FROM t_if_reader GROUP BY x) HAVING if(1, sum(k) > 0, sum(c) > 0) ORDER BY if(0, max(c), max(k)));

SELECT 'The function remains: a column of a union, of a view, of a table that is not MergeTree';
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(k), sum(c)) FROM (SELECT x AS k, y AS c FROM t_if_reader UNION ALL SELECT x, y FROM t_if_reader));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(k), sum(c)) FROM v_if_reader);
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(y)) FROM t_if_reader_memory);
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(y)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_reader));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(z)) FROM (SELECT x, y + 1 AS z FROM t_if_reader_memory));

SELECT 'The function is replaced: the chosen argument reads the column as well';
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(c), max(c)) FROM (SELECT x AS k, count() AS c FROM t_if_reader GROUP BY x));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(c), max(c)) FROM v_if_reader);
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x + y), max(x) + min(y)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_reader));
SELECT if(1, sum(c), max(c)) FROM v_if_reader;

SELECT 'The function is replaced: an expression of a subquery over the columns that the chosen argument reads';
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x) + count(), sum(z)) FROM (SELECT x, x + 1 AS z FROM t_if_reader_memory));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x) + count(), sum(z)) FROM (SELECT * FROM (SELECT x, x + 1 AS z FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_reader))));
SELECT if(1, sum(x) + count(), sum(z)) FROM (SELECT x, x + 1 AS z FROM t_if_reader_memory);
SELECT if(1, sum(x) + count(), sum(z)) FROM (SELECT * FROM (SELECT x, x + 1 AS z FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_reader)));

SELECT 'The function is replaced: a column of a MergeTree table, an argument of a lambda function';
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(y)) FROM t_if_reader);
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(z)) FROM (SELECT x, y + 1 AS z FROM t_if_reader));
SELECT countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(1, sum(x), sum(arraySum(e -> e + x, [1, 2]))) FROM t_if_reader_memory);

DROP VIEW v_if_reader;
DROP TABLE t_if_reader_memory;
DROP TABLE t_if_reader;
