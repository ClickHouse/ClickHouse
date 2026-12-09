-- A WHERE condition on a JOIN key is copied to the other table, where it also runs on rows with a NULL key.
-- Every result is the same as with query_plan_filter_push_down = 0.

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS ln;
DROP TABLE IF EXISTS r32;
DROP TABLE IF EXISTS llc;
DROP TABLE IF EXISTS rlc;
DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;

CREATE TABLE l (k Nullable(UInt64)) ENGINE = Memory;
CREATE TABLE r (k Nullable(UInt64)) ENGINE = Memory;
CREATE TABLE m (k Nullable(UInt64)) ENGINE = Memory;
CREATE TABLE ln (k Nullable(UInt64)) ENGINE = Memory;
CREATE TABLE r32 (k Nullable(UInt32)) ENGINE = Memory;
CREATE TABLE llc (k LowCardinality(Nullable(String))) ENGINE = Memory;
CREATE TABLE rlc (k LowCardinality(Nullable(String))) ENGINE = Memory;
INSERT INTO l VALUES (1), (6), (7);
INSERT INTO r VALUES (1), (6), (NULL);
INSERT INTO m VALUES (1), (6);
INSERT INTO ln VALUES (1), (NULL);
INSERT INTO r32 VALUES (1), (6), (NULL);
INSERT INTO llc VALUES ('1'), ('6'), ('7');
INSERT INTO rlc VALUES ('1'), ('6'), (NULL);

SELECT 'join kinds';
SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM l LEFT JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM r RIGHT JOIN l ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM l LEFT SEMI JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM l LEFT ANTI JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM l LEFT JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5 SETTINGS join_use_nulls = 1;

SELECT 'key kinds';
SELECT count() FROM llc INNER JOIN rlc ON llc.k = rlc.k WHERE CAST(llc.k, 'String') > '5';
SELECT count() FROM l INNER JOIN r32 ON l.k = r32.k WHERE CAST(l.k, 'UInt64') > 5;
SELECT count() FROM l INNER JOIN r ON l.k + 5 = r.k WHERE CAST(l.k + 5, 'UInt64') > 5;
SELECT count() FROM l INNER JOIN m ON l.k = m.k INNER JOIN r ON m.k = r.k WHERE CAST(l.k, 'UInt64') > 5;

SELECT 'conditions';
-- the NULL key becomes 0 before the function that throws
SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE intDiv(10, ifNull(l.k, 0)) > 0;

SELECT 'rows with a NULL key that stay';
-- NULL matches NULL
SELECT count() FROM ln INNER JOIN r ON ln.k <=> r.k WHERE ifNull(ln.k, 0) = 0;
-- the left table of LEFT JOIN keeps its rows
SELECT count() FROM ln LEFT JOIN r ON ln.k = r.k WHERE ifNull(ln.k, 0) = 0;

SELECT 'plan';
-- the copy that can throw is still pushed down, behind a NULL check
SELECT countIf(explain LIKE '%Filter column: k IS NOT NULL AND CAST(k AS UInt64) > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE CAST(l.k, 'UInt64') > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0);
-- a comparison cannot throw and needs no NULL check
SELECT countIf(explain LIKE '%Filter column: k > 5%'), countIf(explain LIKE '%NOT NULL%') FROM (EXPLAIN actions = 1
    SELECT count() FROM l INNER JOIN r ON l.k = r.k WHERE l.k > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0);

SELECT 'issue 138816';
CREATE TABLE t1 (c1 Nullable(UUID), c2 Nullable(Date32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t2 (c1 Nullable(UUID), c2 Nullable(UUID), c4 Nullable(Date32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t1 SELECT toUUID(concat('00000000-0000-0000-0001-', leftPad(toString(number % 20), 12, '0'))), toDate32('2010-01-01') + number FROM numbers(100);
INSERT INTO t2 SELECT toUUID(concat('00000000-0000-0000-0002-', leftPad(toString(number % 30), 12, '0'))), if(number % 3 = 0, NULL, toUUID(concat('00000000-0000-0000-0001-', leftPad(toString(number % 20), 12, '0')))), if(number % 2 = 0, NULL, toDate32('2010-01-01') + number) FROM numbers(100);

SELECT count(), sum(c) FROM
(
    SELECT a1, count() AS c
    FROM
    (
        SELECT CAST(t1.c1, 'UUID') AS a1, t2.c1 AS a2
        FROM t1 LEFT JOIN t2 ON (t2.c2 = t1.c1) AND ((t2.c4 IS NULL) OR (t1.c2 <= t2.c4))
    )
    WHERE a2 IS NOT NULL AND a1 != toUUID('00000000-0000-0000-0000-000000000001')
    GROUP BY a1
);

DROP TABLE l;
DROP TABLE r;
DROP TABLE m;
DROP TABLE ln;
DROP TABLE r32;
DROP TABLE llc;
DROP TABLE rlc;
DROP TABLE t1;
DROP TABLE t2;
