-- https://github.com/ClickHouse/ClickHouse/issues/146887
-- A frame offset that starts with an identifier named `unbounded` must stay quoted when it is formatted,
-- otherwise it is read back as the keyword `UNBOUNDED`.

SELECT 'The name stays quoted';
SELECT formatQuerySingleLine('SELECT sum(x) OVER (ROWS BETWEEN `unbounded` PRECEDING AND "Unbounded" FOLLOWING) FROM t');
SELECT formatQuerySingleLine('SELECT sum(x) OVER (ORDER BY x RANGE BETWEEN `UNBOUNDED`.x PRECEDING AND `unbounded`(1) FOLLOWING) FROM t');
SELECT formatQuerySingleLine('SELECT sum(x) OVER w FROM t WINDOW w AS (ROWS `unbounded` PRECEDING)');

SELECT 'Nothing to quote';
SELECT formatQuerySingleLine('SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t');
SELECT formatQuerySingleLine('SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN unbounded_rows PRECEDING AND (`unbounded` + 1) FOLLOWING) FROM t');

SELECT 'A view keeps its meaning after it is loaded from the stored definition';
CREATE VIEW v_begin AS WITH 1 AS unbounded
    SELECT number, sum(number) OVER (ORDER BY number ROWS BETWEEN `unbounded` PRECEDING AND CURRENT ROW) AS s FROM numbers(5);
CREATE VIEW v_end AS WITH 1 AS unbounded
    SELECT number, sum(number) OVER (ORDER BY number ROWS BETWEEN CURRENT ROW AND `unbounded` FOLLOWING) AS s FROM numbers(5);
CREATE VIEW v_begin_following AS WITH 1 AS unbounded
    SELECT number, sum(number) OVER (ORDER BY number ROWS BETWEEN `unbounded` FOLLOWING AND UNBOUNDED FOLLOWING) AS s FROM numbers(5);

DETACH TABLE v_begin;
DETACH TABLE v_end;
DETACH TABLE v_begin_following;
ATTACH TABLE v_begin;
ATTACH TABLE v_end;
ATTACH TABLE v_begin_following;

SELECT groupArray(s) FROM (SELECT s FROM v_begin ORDER BY number);
SELECT groupArray(s) FROM (SELECT s FROM v_end ORDER BY number);
SELECT groupArray(s) FROM (SELECT s FROM v_begin_following ORDER BY number);

DROP VIEW v_begin;
DROP VIEW v_end;
DROP VIEW v_begin_following;
