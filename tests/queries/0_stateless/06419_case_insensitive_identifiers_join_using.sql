-- `JOIN ... USING` with `enable_case_insensitive_syntax`: the names of a key can differ in case between the sides and from the query.
-- Every query over the mixed-case tables is followed by its lower-case twin with the setting off: the rows are the same.

DROP TABLE IF EXISTS mixed_l;
DROP TABLE IF EXISTS mixed_r;
DROP TABLE IF EXISTS mixed_q;
DROP TABLE IF EXISTS mixed_a;
DROP TABLE IF EXISTS lower_l;
DROP TABLE IF EXISTS lower_r;
DROP TABLE IF EXISTS lower_q;
DROP TABLE IF EXISTS lower_a;

CREATE TABLE mixed_l (Key UInt8, L String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mixed_r (KEY UInt32, R String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mixed_q (Key UInt16, Q String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mixed_a (Arr Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE lower_l (key UInt8, l String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE lower_r (key UInt32, r String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE lower_q (key UInt16, q String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE lower_a (arr Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO mixed_l VALUES (1, 'l1'), (2, 'l2');
INSERT INTO mixed_r VALUES (1, 'r1'), (3, 'r3');
INSERT INTO mixed_q VALUES (1, 'q1'), (4, 'q4');
INSERT INTO mixed_a VALUES ([1, 3]);
INSERT INTO lower_l SELECT * FROM mixed_l;
INSERT INTO lower_r SELECT * FROM mixed_r;
INSERT INTO lower_q SELECT * FROM mixed_q;
INSERT INTO lower_a SELECT * FROM mixed_a;

SET enable_case_insensitive_syntax = 1;

SELECT '-- the merged key has the values of both sides and their common type';
SELECT Key, toTypeName(Key), L, R FROM mixed_l FULL JOIN mixed_r USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT key, toTypeName(key), l, r FROM lower_l FULL JOIN lower_r USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;
SELECT count() FROM mixed_l FULL JOIN mixed_r USING (Key) WHERE KEY = 3;
SELECT count() FROM lower_l FULL JOIN lower_r USING (key) WHERE key = 3 SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- a matcher returns it once, under the real name of the left column';
SELECT * FROM mixed_l FULL JOIN mixed_r USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM lower_l FULL JOIN lower_r USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;
SELECT COLUMNS('^Key$') FROM mixed_l FULL JOIN mixed_r USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT COLUMNS('^key$') FROM lower_l FULL JOIN lower_r USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;
SELECT * EXCEPT (Key) FROM mixed_l FULL JOIN mixed_r USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT * EXCEPT (key) FROM lower_l FULL JOIN lower_r USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- a chain of joins';
SELECT * FROM mixed_l FULL JOIN mixed_r USING (Key) FULL JOIN mixed_q USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM lower_l FULL JOIN lower_r USING (key) FULL JOIN lower_q USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;
SELECT * FROM mixed_l AS a INNER JOIN mixed_r AS b ON a.Key = b.KEY INNER JOIN mixed_q AS c USING (Key) FORMAT TSVWithNames;
SELECT * FROM lower_l AS a INNER JOIN lower_r AS b ON a.key = b.key INNER JOIN lower_q AS c USING (key) FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- a qualified column has the values of its side';
SELECT mixed_l.Key, L, R FROM mixed_l RIGHT JOIN mixed_r USING (Key) ORDER BY ALL FORMAT TSVWithNames;
SELECT lower_l.key, l, r FROM lower_l RIGHT JOIN lower_r USING (key) ORDER BY ALL FORMAT TSVWithNames SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- a key with an alias, an ARRAY JOIN key, a key of a subquery';
SELECT Key, L, R FROM mixed_l FULL JOIN mixed_r USING (Key AS KEY) ORDER BY ALL;
SELECT key, l, r FROM lower_l FULL JOIN lower_r USING (key AS key) ORDER BY ALL SETTINGS enable_case_insensitive_syntax = 0;
SELECT Elem, R FROM mixed_a ARRAY JOIN Arr AS Elem JOIN (SELECT KEY AS ELEM, R FROM mixed_r) AS s USING (Elem) ORDER BY ALL;
SELECT elem, r FROM lower_a ARRAY JOIN arr AS elem JOIN (SELECT key AS elem, r FROM lower_r) AS s USING (elem) ORDER BY ALL SETTINGS enable_case_insensitive_syntax = 0;
SELECT Key, L, C FROM mixed_l FULL JOIN (SELECT KEY, count() AS C FROM mixed_r GROUP BY KEY) AS s USING (Key) ORDER BY ALL;
SELECT key, l, c FROM lower_l FULL JOIN (SELECT key, count() AS c FROM lower_r GROUP BY key) AS s USING (key) ORDER BY ALL SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- the key of a NATURAL JOIN';
SELECT KEY, L, Q FROM mixed_l NATURAL FULL JOIN mixed_q ORDER BY ALL;
SELECT key, l, q FROM lower_l NATURAL FULL JOIN lower_q ORDER BY ALL SETTINGS enable_case_insensitive_syntax = 0;

DROP TABLE mixed_l;
DROP TABLE mixed_r;
DROP TABLE mixed_q;
DROP TABLE mixed_a;
DROP TABLE lower_l;
DROP TABLE lower_r;
DROP TABLE lower_q;
DROP TABLE lower_a;
