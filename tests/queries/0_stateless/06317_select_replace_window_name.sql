-- SELECT * REPLACE must not rewrite a window name in OVER w that equals a replaced column.
-- https://github.com/ClickHouse/ClickHouse/issues/144086

SELECT * REPLACE (w * 10 AS w), row_number() OVER w AS rn FROM (SELECT number AS w, number AS x FROM numbers(3)) WINDOW w AS (ORDER BY x) ORDER BY x;
SELECT * REPLACE (w * 10 AS w) FROM (SELECT number AS w, number AS x FROM numbers(3)) WINDOW w AS (ORDER BY x) ORDER BY row_number() OVER w DESC;
SELECT * REPLACE (w * 10 AS w) FROM (SELECT number AS w, number AS x FROM numbers(3)) WINDOW w AS (ORDER BY x) QUALIFY row_number() OVER w <= 2 ORDER BY x;
SELECT * REPLACE (v AS w), count() OVER w AS c FROM (SELECT number AS w, number AS v FROM numbers(3)) WINDOW w AS (), v AS (ORDER BY v ROWS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY v;
SELECT * REPLACE (v AS w) FROM (SELECT number AS w, number AS v FROM numbers(3)) WINDOW w AS (), v AS (ORDER BY v ROWS BETWEEN CURRENT ROW AND CURRENT ROW) QUALIFY count() OVER w = 3 ORDER BY v;
