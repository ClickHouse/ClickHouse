-- Tags: no-fasttest, shard
-- no-fasttest: COLLATE needs ICU; shard: remote() over 127.0.0.{2,3}

-- ORDER BY tuple(...) COLLATE with an element that does not support collation sorts like the tuple key.
-- ICU 'en' order is a < A < b < B, byte order is A < B < a < b.
SELECT number FROM numbers(3) ORDER BY tuple(toString(number), number) COLLATE 'en';

SELECT s, n FROM values('s String, n UInt64', ('b', 1), ('A', 2), ('a', 3), ('B', 4), ('a', 0)) ORDER BY (s, n) COLLATE 'en';
SELECT n, s FROM values('n UInt64, s String', (1, 'b'), (1, 'A'), (0, 'B'), (0, 'a')) ORDER BY (n, s) COLLATE 'en';
SELECT n, s FROM values('n UInt64, s String', (1, 'b'), (1, 'A'), (0, 'B'), (0, 'a')) ORDER BY (n, s) DESC COLLATE 'en';

SELECT n, s FROM values('n UInt64, s Nullable(String)', (1, 'b'), (1, NULL), (1, 'A'), (0, 'B'), (0, 'a')) ORDER BY (n, s) COLLATE 'en';
SELECT n, s FROM values('n UInt64, s LowCardinality(String)', (1, 'b'), (1, 'A'), (0, 'B'), (0, 'a')) ORDER BY (n, s) COLLATE 'en';
SELECT n, s FROM values('n UInt64, s Array(String)', (1, ['b']), (1, ['A']), (0, ['B']), (0, ['a'])) ORDER BY (n, s) COLLATE 'en';
SELECT n, s FROM values('n UInt64, s Tuple(String, UInt64)', (1, ('b', 0)), (1, ('A', 0)), (0, ('B', 0)), (0, ('a', 0))) ORDER BY (n, s) COLLATE 'en';

SELECT n, s FROM remote('127.0.0.{2,3}', values('n UInt64, s String', (1, 'b'), (1, 'A'), (0, 'B'), (0, 'a'))) ORDER BY (n, s) COLLATE 'en';

-- Same error as `ORDER BY number COLLATE 'en'` when no element supports collation.
SELECT number FROM numbers(3) ORDER BY (number, number + 1) COLLATE 'en'; -- { serverError BAD_COLLATION }

-- A tuple of collatable elements is still split, a mixed one is kept whole.
SELECT sum(countSubstrings(explain, 'COLLATE')) FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT toString(number) AS s FROM numbers(2) ORDER BY (s, s || 'x') COLLATE 'en');
SELECT sum(countSubstrings(explain, 'COLLATE')) FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT toString(number) AS s FROM numbers(2) ORDER BY (number, s) COLLATE 'en');

-- Unresolved table function arguments.
SELECT * FROM view(SELECT toString(number) AS s FROM numbers(2) ORDER BY (s, s) COLLATE 'en');
SELECT * FROM view(SELECT toString(number) AS s FROM numbers(2) ORDER BY (number, s) COLLATE 'en');
SELECT count() FROM remote('127.0.0.{2,3}', numbers(3))
WHERE number IN (SELECT n FROM view(SELECT number AS n, toString(number) AS s FROM numbers(3) ORDER BY (n, s) COLLATE 'en' LIMIT 3))
SETTINGS prefer_localhost_replica = 0;
SELECT count() FROM remote('127.0.0.{2,3}', numbers(3))
WHERE number IN (SELECT n FROM view(SELECT number AS n, toString(number) AS s FROM numbers(3) ORDER BY (n, s) COLLATE 'en' LIMIT 3))
SETTINGS prefer_localhost_replica = 1;
