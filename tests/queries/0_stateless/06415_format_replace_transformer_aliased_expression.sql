-- An alias of an expression inside `REPLACE` must stay in parentheses, otherwise the formatted query cannot be parsed.

SELECT formatQuerySingleLine(q) AS formatted, formatQuerySingleLine(formatted) = formatted AS is_stable
FROM
(
    SELECT arrayJoin([
        'SELECT * REPLACE ((b AS x) AS a) FROM t',
        'SELECT * REPLACE ((b + 1 AS x) AS a) FROM t',
        'SELECT * REPLACE (((b + 1) AS x) AS a) FROM t',
        'SELECT * REPLACE ((f(b) AS x) AS a, (1 AS y) AS c) FROM t',
        'SELECT * REPLACE (((SELECT 1) AS x) AS a) FROM t',
        'SELECT COLUMNS(a) REPLACE STRICT ((b AS x) AS a) FROM t',
        'SELECT * REPLACE (b + 1 AS a) FROM t',
        'SELECT * REPLACE ((b + 1) AS a) FROM t'
    ]) AS q
);

-- The definition of a view is stored as a formatted query and parsed again on `ATTACH`.
DROP VIEW IF EXISTS v;
CREATE VIEW v AS SELECT * REPLACE ((b AS x) AS a), x FROM (SELECT 1 AS a, 2 AS b);
DETACH TABLE v;
ATTACH TABLE v;
SELECT * FROM v;
DROP VIEW v;
