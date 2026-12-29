-- Tags: shard
-- An `ASOF JOIN` with a constant-false condition, followed by another join: the keys and the inequality must stay in the `ON`.
-- https://github.com/ClickHouse/ClickHouse/issues/147629

CREATE TABLE fa (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE fb AS fa;
CREATE TABLE fc AS fa;
INSERT INTO fa SELECT number % 7, number FROM numbers(20);
INSERT INTO fb SELECT number % 5 * 2, number FROM numbers(20);
INSERT INTO fc SELECT number % 3 * 3, number FROM numbers(9);

SELECT 'only count', count()
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 INNER JOIN fc AS c ON a.id = c.id;

SELECT 'left, inner', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 INNER JOIN fc AS c ON a.id = c.id;

SELECT 'inner, inner', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fa AS a ASOF JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 INNER JOIN fc AS c ON a.id = c.id;

SELECT 'left, left', count(), sum(a.v), sum(b.v), sum(c.v)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 LEFT JOIN fc AS c ON a.id = c.id;

SELECT 'parentheses', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND (a.v >= b.v AND 1 = 2) INNER JOIN fc AS c ON a.id = c.id;

SELECT 'comma join', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2, fc AS c;

SELECT 'array join', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 ARRAY JOIN [1, 2] AS x;

SELECT 'two asof joins', count(), countIf(b.v > 0), countIf(c.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 ASOF LEFT JOIN fc AS c ON a.id = c.id AND a.v >= c.v AND 1 = 2;

SELECT 'middle of four tables', count(), countIf(b.v > 0)
FROM fa AS a INNER JOIN fc AS c ON a.id = c.id ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND 1 = 2 INNER JOIN fc AS d ON a.id = d.id;

WITH (x, y) -> (x >= y AND 1 = 2) AS f
SELECT 'lambda', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND f(a.v, b.v) INNER JOIN fc AS c ON a.id = c.id;

-- These conditions read columns and are still replaced by constants: the `OR` is always true, and `CAST` needs a constant type name.
SELECT 'always true or', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND (a.v > 1 OR b.v > 2 OR 1 = 1) INNER JOIN fc AS c ON a.id = c.id;

SELECT 'constant type name', count(), countIf(b.v > 0)
FROM fa AS a ASOF LEFT JOIN fb AS b ON a.id = b.id AND CAST(a.v, toTypeName(b.v)) >= b.v INNER JOIN fc AS c ON a.id = c.id;

-- A constant call in this `ON` is still evaluated on the initiator: the current database of the shard is a different one.
SELECT 'remote', count(), countIf(b.v > 0)
FROM remote('127.0.0.2', currentDatabase(), fa) AS a
ASOF LEFT JOIN fb AS b ON a.id = b.id AND a.v >= b.v AND {CLICKHOUSE_DATABASE:String} = currentDatabase()
INNER JOIN fc AS c ON a.id = c.id;

DROP TABLE fa;
DROP TABLE fb;
DROP TABLE fc;
