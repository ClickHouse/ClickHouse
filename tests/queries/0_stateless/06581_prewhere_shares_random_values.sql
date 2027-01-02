-- Tags: shard
-- https://github.com/ClickHouse/ClickHouse/issues/148153
-- A random value computed in PREWHERE must have the same value in the rest of the query.
-- Each query returns the number of rows that do not match their own PREWHERE, and whether there are any rows.

DROP TABLE IF EXISTS t_buffer;
DROP TABLE IF EXISTS t_buffer_converted;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_merge;
DROP TABLE IF EXISTS t_distributed;
DROP TABLE IF EXISTS t_merge_distributed;
DROP TABLE IF EXISTS t_final;
DROP TABLE IF EXISTS t_named;
DROP TABLE IF EXISTS j;

CREATE TABLE t (number UInt64, u UInt64 ALIAS number + 1, r UInt32 ALIAS rand(), ru UInt32 ALIAS rand(u)) ENGINE = MergeTree ORDER BY number;
INSERT INTO t SELECT number FROM numbers(1000);
CREATE TABLE j (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO j SELECT number FROM numbers(1000);

SELECT 'issue', countIf(s[1] != number), count() > 0 FROM (SELECT number, arrayShuffle([number, number + 1, number + 2]) AS s FROM t PREWHERE s[1] = number);
SELECT 'issue, no short circuit', countIf(s[1] != number), count() > 0 FROM (SELECT number, arrayShuffle([number, number + 1, number + 2]) AS s FROM t PREWHERE s[1] = number) SETTINGS short_circuit_function_evaluation = 'disable';

SELECT 'SELECT', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand() AS x FROM t PREWHERE x % 2 = 1);
SELECT 'WHERE', count(), 1 FROM t PREWHERE rand() % 2 = 1 WHERE rand() % 2 != 1;
SELECT 'deterministic guard', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand() AS x FROM t PREWHERE number < 800 AND x % 2 = 1);
SELECT 'GROUP BY', countIf(x != 1), count() > 0 FROM (SELECT rand() % 2 AS x FROM t PREWHERE x = 1 GROUP BY x);
SELECT 'window', countIf(x % 2 != 1), sum(c) > 0 FROM (SELECT rand() AS x, count() OVER (PARTITION BY x % 2) AS c FROM t PREWHERE x % 2 = 1);
SELECT 'whole filter', countIf(x != 1), count() > 0 FROM (SELECT randBernoulli(0.5) AS x FROM t PREWHERE x);
SELECT 'lambda', countIf(a[1] % 2 != 1), count() > 0 FROM (SELECT arrayMap(x -> rand(x), [number]) AS a FROM t PREWHERE a[1] % 2 = 1);
SELECT 'lambda in SELECT only', countIf(a[1] % 2 != 1), count() > 0 FROM (SELECT arrayMap(x -> rand(), [number]) AS a FROM t PREWHERE rand() % 2 = 1);

SELECT 'ALIAS column', countIf(r % 2 != 1), count() > 0 FROM (SELECT r FROM t PREWHERE r % 2 = 1);
SELECT 'ALIAS column over ALIAS column', countIf(ru % 2 != 1), count() > 0 FROM (SELECT u, ru FROM t PREWHERE ru % 2 = 1);
SELECT 'ALIAS column as argument', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand(u) AS x FROM t PREWHERE x % 2 = 1);
SELECT 'ALIAS column in subquery', countIf(x NOT IN (1, 2)), count() > 0 FROM (SELECT rand() % 4 AS x FROM t PREWHERE x IN (SELECT u FROM t WHERE number < 2));

SELECT 'INNER JOIN', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand(t.number) AS x FROM t INNER JOIN j ON t.number = j.k PREWHERE x % 2 = 1);
SELECT 'LEFT JOIN', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand(t.number) AS x FROM t LEFT JOIN j ON t.number = j.k PREWHERE x % 2 = 1);
SELECT 'JOIN ON', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand(t.number) AS x FROM t INNER JOIN j ON t.number = j.k AND rand(t.number) % 2 = 1 PREWHERE x % 2 = 1);
SELECT 'ARRAY JOIN', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand(number) AS x, a FROM t ARRAY JOIN [1, 2] AS a PREWHERE x % 2 = 1);
SELECT 'ARRAY JOIN of the value', countIf(a % 2 != 1), count() > 0 FROM (SELECT a FROM t ARRAY JOIN [rand(number)] AS a PREWHERE rand(number) % 2 = 1);

CREATE TABLE t_memory (number UInt64) ENGINE = Memory;
INSERT INTO t_memory SELECT number FROM numbers(1000);
CREATE TABLE t_merge (number UInt64) ENGINE = Merge(currentDatabase(), '^t$');
CREATE TABLE t_distributed (number UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), 't');
CREATE TABLE t_merge_distributed (number UInt64) ENGINE = Merge(currentDatabase(), '^t_distributed$');

SELECT 'Memory', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand() AS x FROM t_memory PREWHERE x % 2 = 1);
SELECT 'Memory, virtual column', countIf(x % 2 != 1), countIf(_table = 't_memory') > 0 FROM (SELECT _table, rand(number) AS x FROM t_memory PREWHERE x % 2 = 1);
SELECT 'Merge', countIf(x % 2 != 1), count() > 0 FROM (SELECT rand() AS x FROM t_merge PREWHERE x % 2 = 1);

-- Both the destination and the buffer have rows. The second table declares the column differently, so the rows of the destination are converted.
CREATE TABLE t_buffer (number UInt64) ENGINE = Buffer(currentDatabase(), 't', 1, 1000, 1000, 1000000, 10000000, 1000000000, 10000000000);
CREATE TABLE t_buffer_converted (number UInt32) ENGINE = Buffer(currentDatabase(), 't', 1, 1000, 1000, 1000000, 10000000, 1000000000, 10000000000);
INSERT INTO t_buffer SELECT number + 1000 FROM numbers(1000);
INSERT INTO t_buffer_converted SELECT number + 1000 FROM numbers(1000);
SELECT 'Buffer', countIf(x % 2 != 1), uniq(number >= 1000) = 2 FROM (SELECT number, rand(number) AS x FROM t_buffer PREWHERE x % 2 = 1);
SET send_logs_level = 'error';
SELECT 'Buffer, other type', countIf(x % 2 != 1), uniq(number >= 1000) = 2 FROM (SELECT number, rand(number) AS x FROM t_buffer_converted PREWHERE x % 2 = 1);

SELECT 'remote, window', countIf(x % 2 != 1), sum(c) > 0 FROM (SELECT rand() AS x, count() OVER () AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t) PREWHERE x % 2 = 1) SETTINGS prefer_localhost_replica = 0;
SELECT 'remote and local, window', countIf(x % 2 != 1), sum(c) > 0 FROM (SELECT rand() AS x, count() OVER () AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t) PREWHERE x % 2 = 1) SETTINGS prefer_localhost_replica = 1;

-- The value is not taken from PREWHERE in the queries below.
-- `rand` can return 0 too, so a few zeros are not an error.

-- The value would be 0, because a Distributed table under Merge returns only its own columns.
SELECT 'Merge over Distributed, JOIN', countIf(x = 0) > 10, count() > 0 FROM (SELECT rand(m.number) AS x FROM t_merge_distributed AS m INNER JOIN j ON m.number = j.k PREWHERE x % 2 = 1);

-- The value would be 0 or NULL for the rows of `j` without a match.
SELECT 'RIGHT JOIN', countIf(x = 0) > 10, count() FROM (SELECT rand() AS x FROM t RIGHT JOIN j ON t.number = j.k PREWHERE x % 2 = 1) SETTINGS join_use_nulls = 0;
SELECT 'RIGHT JOIN, NULL', countIf(x = 0) > 10, count() FROM (SELECT rand() AS x FROM t RIGHT JOIN j ON t.number = j.k PREWHERE x % 2 = 1) SETTINGS join_use_nulls = 1;

-- The key of the right side would depend on both sides, which ASOF JOIN does not support.
SELECT 'JOIN ON, function without columns', sum(x) > 0, count() > 0 FROM (SELECT rand() AS x FROM t ASOF INNER JOIN j ON t.number = j.k + rand() % 1 AND t.number >= j.k PREWHERE x % 2 = 1);
SELECT 'JOIN ON, nested functions without columns', sum(x) > 0, count() > 0 FROM (SELECT rand() AS x FROM t ASOF INNER JOIN j ON t.number = j.k + rand(rand()) % 1 AND t.number >= j.k PREWHERE rand(rand()) % 2 = 1);

-- SummingMergeTree would sum the values.
CREATE TABLE t_final (number UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY number;
INSERT INTO t_final SELECT number, 1 FROM numbers(1000);
INSERT INTO t_final SELECT number, 1 FROM numbers(1000);
SELECT 'FINAL', sum(v), max(x) FROM (SELECT v, randBernoulli(0.5) AS x FROM t_final FINAL PREWHERE x < 2);

-- The function must not be executed on the rows that the guard filters out.
SELECT 'guard of an exception', count() FROM (SELECT arrayShuffle([intDiv(100, number), 1]) AS s FROM t PREWHERE number != 0 AND s[1] >= 0);
SELECT 'guard of an exception, Memory', count() FROM (SELECT arrayShuffle([intDiv(100, number), 1]) AS s FROM t_memory PREWHERE number != 0 AND s[1] >= 0);

-- The read would return the value under the name of the column.
CREATE TABLE t_named (number UInt64, `rand(number)` UInt32) ENGINE = MergeTree ORDER BY number;
INSERT INTO t_named SELECT number, 7 FROM numbers(1000);
SELECT 'column with the name of the function', countIf(c != 7), count() > 0, uniq(x) > 1 FROM (SELECT `rand(number)` AS c, rand(number) AS x FROM t_named PREWHERE rand(number) % 2 = 1);

DROP TABLE t_buffer;
DROP TABLE t_buffer_converted;
DROP TABLE t_named;
DROP TABLE t_final;
DROP TABLE t_merge_distributed;
DROP TABLE t_distributed;
DROP TABLE t_merge;
DROP TABLE t_memory;
DROP TABLE j;
DROP TABLE t;
