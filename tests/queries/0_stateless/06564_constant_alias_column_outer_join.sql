-- Tags: shard

-- A constant ALIAS column of a table that an outer JOIN fills must have the default value or NULL in the rows
-- without a match, like the non-constant ALIAS column `d` next to it.

-- `l` is a Memory table, so parallel replicas do not read it.
CREATE TABLE l (k UInt32, x String) ENGINE = Memory;
CREATE TABLE r (k UInt32, v String, c String ALIAS 'const', n UInt8 ALIAS 2 + 3, p String ALIAS '$.a', d String ALIAS concat(v, '!')) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_memory (k UInt32, v String, c String ALIAS 'const', d String ALIAS concat(v, '!')) ENGINE = Memory;
CREATE TABLE r_join (k UInt32, v String, c String ALIAS 'const', d String ALIAS concat(v, '!')) ENGINE = Join(ALL, LEFT, k);
CREATE TABLE s (y String, z UInt8) ENGINE = MergeTree ORDER BY y;
-- `c` is constant and `d` is not, but both are 5, and the keys of `u` have another type.
CREATE TABLE r_key (k UInt32, c UInt8 ALIAS 5, d UInt8 ALIAS k + 4) ENGINE = MergeTree ORDER BY k;
CREATE TABLE u (x String, c UInt64, d UInt64) ENGINE = Memory;

INSERT INTO l VALUES (1, 'a'), (2, 'b');
INSERT INTO r (k, v) VALUES (1, 'hi'), (3, 'lo');
INSERT INTO r_memory (k, v) VALUES (1, 'hi');
INSERT INTO r_join (k, v) VALUES (1, 'hi');
INSERT INTO s VALUES ('const', 7);
INSERT INTO r_key (k) VALUES (1);
INSERT INTO u VALUES ('m', 5, 5), ('o', 6, 6);

SELECT '-- LEFT';
SELECT l.k, r.c, r.d, r.n FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT l.k, r.c, r.d, r.n, toTypeName(r.c) FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 1;
SELECT '-- RIGHT';
SELECT l.k, r.c, r.d, r.n FROM r RIGHT JOIN l ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT l.k, r.c, r.d, r.n, toTypeName(r.c) FROM r RIGHT JOIN l ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 1;
SELECT '-- LEFT, in the condition too';
SELECT l.k, r.c, r.d FROM l LEFT JOIN r ON l.k = r.k AND r.c = 'const' ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT l.k, r.c, r.d FROM l LEFT JOIN r ON l.k = r.k AND r.c = 'const' ORDER BY l.k SETTINGS join_use_nulls = 1;
SELECT '-- FULL';
SELECT l.k, r.k, r.c, r.d FROM l FULL JOIN r ON l.k = r.k ORDER BY l.k, r.k SETTINGS join_use_nulls = 0;
SELECT l.k, r.k, r.c, r.d FROM l FULL JOIN r ON l.k = r.k ORDER BY l.k, r.k SETTINGS join_use_nulls = 1;
SELECT l.k, r.k, r.c, r.d FROM r FULL JOIN l ON l.k = r.k ORDER BY l.k, r.k SETTINGS join_use_nulls = 0;
SELECT '-- LEFT ANTI';
SELECT l.k, r.c, r.d FROM l LEFT ANTI JOIN r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT '-- Memory and Join engines';
SELECT l.k, r.c, r.d FROM l LEFT JOIN r_memory AS r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT l.k, r.c, r.d FROM l LEFT JOIN r_join AS r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;

SELECT '-- WHERE';
SELECT count() FROM l LEFT JOIN r ON l.k = r.k WHERE r.c = '' SETTINGS join_use_nulls = 0;
SELECT count() FROM l LEFT JOIN r ON l.k = r.k WHERE r.c IS NULL SETTINGS join_use_nulls = 1;
SELECT '-- GROUP BY';
SELECT r.c, count() FROM l LEFT JOIN r ON l.k = r.k GROUP BY r.c ORDER BY r.c SETTINGS join_use_nulls = 0;
SELECT '-- window and lambda';
SELECT l.k, count() OVER (PARTITION BY r.c) FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT l.k, arrayMap(e -> concat(e, r.c), [l.x]) FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT '-- key of the next JOIN';
SELECT l.k, r.c, s.z FROM l LEFT JOIN r ON l.k = r.k LEFT JOIN s ON r.c = s.y ORDER BY l.k SETTINGS join_use_nulls = 0;
SELECT '-- USING';
SELECT c, t.c, r.c FROM (SELECT arrayJoin(['const', 'other']) AS c) AS t FULL JOIN r_memory AS r USING (c) ORDER BY c SETTINGS join_use_nulls = 0;

-- The key `c` and the key `d` must give the same result.
SELECT '-- USING with different types, LEFT';
SELECT x, k, u.c, r.c, c, toTypeName(r.c) FROM u LEFT JOIN r_key AS r USING (c) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT x, k, u.d, r.d, d, toTypeName(r.d) FROM u LEFT JOIN r_key AS r USING (d) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT x, k, u.c, r.c, c, toTypeName(r.c) FROM u LEFT JOIN r_key AS r USING (c) ORDER BY x SETTINGS join_use_nulls = 1;
SELECT x, k, u.d, r.d, d, toTypeName(r.d) FROM u LEFT JOIN r_key AS r USING (d) ORDER BY x SETTINGS join_use_nulls = 1;
SELECT '-- USING with different types, FULL';
SELECT x, k, u.c, r.c, c, toTypeName(r.c) FROM (SELECT * FROM u WHERE x = 'o') AS u FULL JOIN r_key AS r USING (c) ORDER BY c SETTINGS join_use_nulls = 0;
SELECT x, k, u.d, r.d, d, toTypeName(r.d) FROM (SELECT * FROM u WHERE x = 'o') AS u FULL JOIN r_key AS r USING (d) ORDER BY d SETTINGS join_use_nulls = 0;
SELECT x, k, u.c, r.c, c, toTypeName(r.c) FROM (SELECT * FROM u WHERE x = 'o') AS u FULL JOIN r_key AS r USING (c) ORDER BY c SETTINGS join_use_nulls = 1;
SELECT x, k, u.d, r.d, d, toTypeName(r.d) FROM (SELECT * FROM u WHERE x = 'o') AS u FULL JOIN r_key AS r USING (d) ORDER BY d SETTINGS join_use_nulls = 1;
SELECT '-- USING with different types, RIGHT';
SELECT x, k, u.c, r.c, c, toTypeName(r.c) FROM r_key AS r RIGHT JOIN u USING (c) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT x, k, u.d, r.d, d, toTypeName(r.d) FROM r_key AS r RIGHT JOIN u USING (d) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT '-- USING, one column in two keys';
SELECT x, k, u.c, u.d, r.c, toTypeName(r.c) FROM u LEFT JOIN r_key AS r USING (c, d AS c) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT x, k, u.c, u.d, r.d, toTypeName(r.d) FROM u LEFT JOIN r_key AS r USING (d, c AS d) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT x, k FROM u INNER JOIN r_key AS r USING (c, d AS c) ORDER BY x SETTINGS join_use_nulls = 0;
SELECT '-- USING with different types, three tables';
SELECT t.x, k, w.x, r.c, c, toTypeName(r.c) FROM (SELECT * FROM u WHERE x = 'o') AS t FULL JOIN r_key AS r USING (c) RIGHT JOIN u AS w USING (c) ORDER BY w.x SETTINGS join_use_nulls = 1;
SELECT t.x, k, w.x, r.d, d, toTypeName(r.d) FROM (SELECT * FROM u WHERE x = 'o') AS t FULL JOIN r_key AS r USING (d) RIGHT JOIN u AS w USING (d) ORDER BY w.x SETTINGS join_use_nulls = 1;
SELECT t.x, k, t.c, r.c, c FROM (SELECT 'q' AS x, 7::UInt8 AS c) AS t FULL JOIN r_key AS r USING (c) INNER JOIN (SELECT arrayJoin([5, 7])::Nullable(UInt32) AS c) AS w USING (c) ORDER BY k SETTINGS join_use_nulls = 0;
SELECT t.x, k, t.d, r.d, d FROM (SELECT 'q' AS x, 7::UInt8 AS d) AS t FULL JOIN r_key AS r USING (d) INNER JOIN (SELECT arrayJoin([5, 7])::Nullable(UInt32) AS d) AS w USING (d) ORDER BY k SETTINGS join_use_nulls = 0;

SELECT '-- the column stays a constant where no rows are filled';
SELECT l.k, r.c, JSON_VALUE('{"a":"1"}', r.p) FROM l INNER JOIN r ON l.k = r.k ORDER BY l.k;
SELECT l.k, r.c, JSON_VALUE('{"a":"1"}', r.p) FROM l LEFT SEMI JOIN r ON l.k = r.k ORDER BY l.k;
SELECT c, count() FROM r GROUP BY c WITH ROLLUP ORDER BY c;

-- The query sent to a shard has the constant itself instead of the column, so the shard returns no columns here.
-- Only check that the initiator expects the same.
SELECT r.c, count() OVER () FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS l LEFT JOIN r ON l.k = r.k FORMAT Null;

DROP TABLE l, r, r_memory, r_join, s, r_key, u;
