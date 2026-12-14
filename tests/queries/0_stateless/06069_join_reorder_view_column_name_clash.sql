-- Join reordering must not mix up a column renamed outside a view with a column of the same name inside it.
-- https://github.com/ClickHouse/ClickHouse/issues/132731

SET enable_analyzer = 1;
SET join_use_nulls = 0;
SET query_plan_optimize_join_order_algorithm = 'dpsub';
SET query_plan_optimize_join_order_conflict_detector = 'c';

DROP VIEW IF EXISTS v;
DROP TABLE IF EXISTS t;
DROP VIEW IF EXISTS code10_nf_v;
DROP TABLE IF EXISTS code10_nf_t;

CREATE TABLE t (c0 Int32, c1 Nullable(Int32)) ENGINE = MergeTree ORDER BY c0;
INSERT INTO t VALUES (0, NULL), (1, 1), (2, NULL), (3, 3);

-- Inside the view, `q` is `__table2`, as is `l` in the queries below.
CREATE VIEW v AS
SELECT q.k AS k, q.v AS v
FROM (SELECT c0 AS k, c1 AS v FROM t) AS q
INNER JOIN numbers(3) AS n ON q.k = toInt32(n.number);

SELECT *
FROM
(
    SELECT l.k AS lk, r.k AS rk, r.v AS rv
    FROM
    (
        SELECT q.k AS k
        FROM (SELECT c0 AS k FROM t) AS q
        INNER JOIN numbers(2) AS n ON q.k = toInt32(n.number)
    ) AS l
    RIGHT JOIN v AS r ON l.k = r.k
) AS z
ORDER BY ALL;

SELECT '--';

SELECT *
FROM
(
    SELECT l.k AS lk, r.k AS rk, r.v AS rv
    FROM
    (
        SELECT q.k AS k
        FROM (SELECT c0 AS k FROM t) AS q
        INNER JOIN numbers(4) AS n ON q.k = toInt32(n.number)
    ) AS l
    FULL JOIN v AS r ON l.k = r.k
) AS z
ORDER BY ALL;

SELECT '--';

-- The outer join is not needed: the inner and left joins hit the same clash.
SELECT *
FROM
(
    SELECT l.k AS lk, r.k AS rk, r.v AS rv
    FROM
    (
        SELECT q.k AS k
        FROM (SELECT c0 AS k FROM t) AS q
        INNER JOIN numbers(2) AS n ON q.k = toInt32(n.number)
    ) AS l
    INNER JOIN v AS r ON l.k = r.k
) AS z
ORDER BY ALL;

SELECT '--';

SELECT *
FROM
(
    SELECT l.k AS lk, r.k AS rk, r.v AS rv
    FROM
    (
        SELECT q.k AS k
        FROM (SELECT c0 AS k FROM t) AS q
        INNER JOIN numbers(4) AS n ON q.k = toInt32(n.number)
    ) AS l
    LEFT JOIN v AS r ON l.k = r.k
) AS z
ORDER BY ALL;

SELECT '--';

-- The query from the issue: a `NATURAL FULL JOIN` that the `WHERE` turns into a `RIGHT JOIN`.
DROP VIEW v;
DROP TABLE t;

CREATE TABLE code10_nf_t
(
    c0 Int32,
    c1 Nullable(Int128)
)
ENGINE = MergeTree
PARTITION BY modulo(toInt64(c0), 3)
ORDER BY c0;

INSERT INTO code10_nf_t VALUES
    (-2147483648, NULL),
    (-2147483648, NULL),
    (-7, NULL),
    (0, CAST('-170141183460469231731687303715884105728', 'Int128')),
    (0, NULL),
    (1, CAST('-170141183460469231731687303715884105728', 'Int128')),
    (6, CAST('170141183460469231731687303715884105727', 'Int128')),
    (6, CAST('170141183460469231731687303715884105727', 'Int128'));

CREATE VIEW code10_nf_v AS
WITH RECURSIVE rec AS
(
    (SELECT toInt32(0) AS n)
    UNION ALL
    (SELECT toInt32(n + 1) AS n FROM rec WHERE n < 3)
)
SELECT q.k AS k, q.v AS v
FROM
(
    SELECT c0 AS k, c1 AS v
    FROM code10_nf_t
    ORDER BY hex(formatRowNoNewline('RowBinary', k, v))
    LIMIT 8
) AS q
ALL INNER JOIN rec ON q.k = rec.n;

SELECT hex(formatRowNoNewline('RowBinary', CAST(z.k AS Int32)))
FROM
(
    SELECT k
    FROM
    (
        SELECT q.k AS k
        FROM (SELECT c0 AS k FROM code10_nf_t) AS q
        ALL INNER JOIN numbers(1) AS rec ON q.k = toInt32(rec.number)
    ) AS l
    NATURAL FULL JOIN
    (
        SELECT k, v AS rv
        FROM code10_nf_v
    ) AS r
    WHERE r.k > r.k AND r.rv IS NULL
) AS z;

DROP VIEW code10_nf_v;
DROP TABLE code10_nf_t;
