-- A recursive CTE with `USING KEY` and `LowCardinality` columns whose recursive member reads
-- the accumulated state `<cte_name>_settled`.

SET enable_analyzer = 1;
SET enable_keyed_recursive_cte = 1;

-- LowCardinality key.
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toLowCardinality(toUInt64(1)) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

-- LowCardinality payload updated on every step.
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT number AS k, toLowCardinality('0') AS s FROM numbers(3)
    UNION ALL
    SELECT t.k, toLowCardinality(toString(toUInt64(t.s) + 1)) FROM t INNER JOIN t_settled AS st ON st.k = t.k WHERE toUInt64(t.s) < 5
)
SELECT k, s FROM t ORDER BY k;

-- LowCardinality nested in other types, and LowCardinality(Nullable).
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT 1 AS k, 0 AS n, [toLowCardinality('0')] AS arr, map(toLowCardinality('0'), 0) AS m,
           tuple(toLowCardinality('0')) AS tup, CAST('0', 'LowCardinality(Nullable(String))') AS ns,
           CAST(toLowCardinality('0'), 'Variant(LowCardinality(String), Array(UInt8))') AS v
    UNION ALL
    SELECT t.k, t.n + 1, [toLowCardinality(toString(t.n + 1))], map(toLowCardinality(toString(t.n + 1)), t.n + 1),
           tuple(toLowCardinality(toString(t.n + 1))), CAST(toString(t.n + 1), 'LowCardinality(Nullable(String))'),
           CAST(toLowCardinality(toString(t.n + 1)), 'Variant(LowCardinality(String), Array(UInt8))')
    FROM t WHERE t.n < 3 AND t.k IN (SELECT k FROM t_settled)
)
SELECT * FROM t;
