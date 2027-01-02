-- A `JOIN` key can be a column that a subquery computes, such as `d` in `(SELECT *, toDate(ts) AS d FROM t)`.
-- A `WHERE` predicate that computes the same expression again from other columns of that subquery is a
-- predicate on the key, so it is also pushed down to the other side of the `JOIN`.
-- Every result below is the one with `query_plan_filter_push_down = 0`.

SET query_plan_filter_push_down = 1;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_r;
DROP TABLE IF EXISTS t_l_mt;
DROP TABLE IF EXISTS t_r_mt;

CREATE TABLE t_l (ts DateTime('UTC'), k UInt64) ENGINE = Memory;
CREATE TABLE t_r (ts DateTime('UTC'), k UInt64) ENGINE = Memory;
INSERT INTO t_l SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 43200, number FROM numbers(12);
INSERT INTO t_r SELECT toDateTime('2020-01-01 06:00:00', 'UTC') + number * 43200, number FROM numbers(5, 12);

SELECT 'A column of a subquery on both sides: the result, then the number of tables the predicate filters';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l INNER JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05';
SELECT countIf(explain LIKE '%ilter column:%toDate(ts) >= %') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l INNER JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05'
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05';
SELECT countIf(explain LIKE '%ilter column:%toDate(ts) >= %') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05'
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l RIGHT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(r.ts) <= '2020-01-04';
SELECT countIf(explain LIKE '%ilter column:%toDate(ts) <= %') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l RIGHT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(r.ts) <= '2020-01-04'
);

SELECT 'The other side gets its own key, which is a column or an expression';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 8;
SELECT countIf(explain LIKE '%ilter column:%k + 1 < 8%'), countIf(explain LIKE '%ilter column:%k < 8%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 8
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k * 2 WHERE l.k + 1 > 11;
SELECT countIf(explain LIKE '%ilter column:%k + 1 > 11%'), countIf(explain LIKE '%ilter column:%k * 2 > 11%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k * 2 WHERE l.k + 1 > 11
);
SELECT count(), sum(l.k), sum(r.k) FROM t_l AS l INNER JOIN (SELECT *, k * 2 AS k2 FROM t_r) AS r ON l.k + 1 = r.k2 WHERE r.k * 2 > 11;
SELECT countIf(explain LIKE '%ilter column:%k + 1 > 11%'), countIf(explain LIKE '%ilter column:%k * 2 > 11%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM t_l AS l INNER JOIN (SELECT *, k * 2 AS k2 FROM t_r) AS r ON l.k + 1 = r.k2 WHERE r.k * 2 > 11
);

SELECT 'The expression of the column reads another computed column of the subquery';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS a, a * 2 AS b FROM t_l) AS l INNER JOIN (SELECT *, k * 2 AS b FROM t_r) AS r ON l.b = r.b WHERE (l.k + 1) * 2 > 14;
SELECT countIf(explain LIKE '%ilter column:%(k + 1) * 2 > 14%'), countIf(explain LIKE '%ilter column:%k * 2 > 14%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS a, a * 2 AS b FROM t_l) AS l INNER JOIN (SELECT *, k * 2 AS b FROM t_r) AS r ON l.b = r.b WHERE (l.k + 1) * 2 > 14
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS a, a * 2 AS b FROM t_l) AS l INNER JOIN (SELECT *, k * 2 AS b FROM t_r) AS r ON l.b = r.b WHERE l.a * 2 > 14;
SELECT countIf(explain LIKE '%ilter column:%(k + 1) * 2 > 14%'), countIf(explain LIKE '%ilter column:%k * 2 > 14%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS a, a * 2 AS b FROM t_l) AS l INNER JOIN (SELECT *, k * 2 AS b FROM t_r) AS r ON l.b = r.b WHERE l.a * 2 > 14
);

SELECT 'A subquery with its own filter';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l WHERE k % 2 = 0) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 10;
SELECT countIf(explain LIKE '%ilter column:%k + 1 < 10%'), countIf(explain LIKE '%ilter column:%k < 10%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS k1 FROM t_l WHERE k % 2 = 0) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 10
);

SELECT 'A predicate on another expression, or one that also reads a column that is not a key, stays on its side';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 2 < 8;
SELECT countIf(explain LIKE '%ilter column:%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 2 < 8
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 8 OR l.k = 9;
SELECT countIf(explain LIKE '%ilter column:%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + 1 < 8 OR l.k = 9
);

SELECT 'A column that is not deterministic is not the same value in the predicate';
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + rand() % 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + rand() % 1 < 8;
SELECT countIf(explain LIKE '%ilter column:%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, k + rand() % 1 AS k1 FROM t_l) AS l INNER JOIN t_r AS r ON l.k1 = r.k WHERE l.k + rand() % 1 < 8
);

SELECT 'A function that writes the names of its arguments gives another value for a renamed column';
SELECT count(), sum(l.n), sum(r.n) FROM (SELECT k AS n, formatRowNoNewline('JSONEachRow', k) AS j FROM t_l) AS l INNER JOIN (SELECT k AS n, formatRowNoNewline('JSONEachRow', k) AS j FROM t_r) AS r ON l.j = r.j WHERE formatRowNoNewline('JSONEachRow', l.n) = '{"n":7}';
SELECT countIf(explain LIKE '%ilter column:%') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT k AS n, formatRowNoNewline('JSONEachRow', k) AS j FROM t_l) AS l INNER JOIN (SELECT k AS n, formatRowNoNewline('JSONEachRow', k) AS j FROM t_r) AS r ON l.j = r.j WHERE formatRowNoNewline('JSONEachRow', l.n) = '{"n":7}'
);

SELECT 'The side that join_use_nulls makes Nullable';
SET join_use_nulls = 1;
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05';
SELECT countIf(explain LIKE '%ilter column:%toDate(ts) >= %') FROM (
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT *, toDate(ts) AS d FROM t_l) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05'
);
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, k + 1 AS k1 FROM t_l) AS l LEFT JOIN (SELECT *, k + 1 AS k1 FROM t_r) AS r ON l.k1 = r.k1 WHERE r.k + 1 IS NULL;
SET join_use_nulls = 0;

SELECT 'The primary key of both tables is used';
CREATE TABLE t_l_mt (ts DateTime('UTC'), k UInt64) ENGINE = MergeTree ORDER BY ts;
CREATE TABLE t_r_mt (ts DateTime('UTC'), k UInt64) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_l_mt SELECT * FROM t_l;
INSERT INTO t_r_mt SELECT * FROM t_r;
SELECT count(), sum(l.k), sum(r.k) FROM (SELECT *, toDate(ts) AS d FROM t_l_mt) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r_mt) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05';
SELECT countIf(explain LIKE '%Condition: (toDate(ts) in %') FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM (SELECT *, toDate(ts) AS d FROM t_l_mt) AS l LEFT JOIN (SELECT *, toDate(ts) AS d FROM t_r_mt) AS r ON l.d = r.d WHERE toDate(l.ts) >= '2020-01-05'
);

DROP TABLE t_l;
DROP TABLE t_r;
DROP TABLE t_l_mt;
DROP TABLE t_r_mt;
