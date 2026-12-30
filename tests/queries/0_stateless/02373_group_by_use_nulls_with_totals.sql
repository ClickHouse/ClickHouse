SELECT number
FROM numbers(10)
GROUP BY number
    WITH TOTALS
ORDER BY number
SETTINGS group_by_use_nulls = 1;

-- Constant GROUP BY keys are folded away before aggregation, so they are not
-- real key columns and keep their constant value in the TOTALS row (they are
-- not nullified). This matches CUBE/ROLLUP/GROUPING SETS WITH TOTALS, where a
-- folded constant key likewise stays constant in the summary rows.
SELECT 1 AS k, count()
FROM numbers(10)
GROUP BY k
    WITH TOTALS
SETTINGS group_by_use_nulls = 1;

-- Mixed real and constant keys: the real key is NULL in the TOTALS row, the
-- folded constant key keeps its value.
SELECT number % 2 AS r, 1 AS c, count()
FROM numbers(10)
GROUP BY r, c
    WITH TOTALS
ORDER BY r
SETTINGS group_by_use_nulls = 1;

-- Expression-level coverage: the key must be analyzed as Nullable in the query
-- tree, not only carry a NULL value at runtime. toTypeName reports Nullable for
-- every row and `k IS NULL` is 1 in the TOTALS row (not folded to 0).
SELECT number AS k, toTypeName(k), k IS NULL
FROM numbers(3)
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;

-- A wrapping subquery sees the WITH TOTALS key as Nullable, so the TOTALS row
-- can be selected with `WHERE k IS NULL`.
SELECT k, toTypeName(k)
FROM
(
    SELECT number AS k
    FROM numbers(3)
    GROUP BY k
        WITH TOTALS
)
WHERE k IS NULL
SETTINGS group_by_use_nulls = 1;

-- GROUP BY ALL WITH TOTALS must behave exactly like the explicit GROUP BY above:
-- the implicitly-collected key is analyzed as Nullable in the query tree (so
-- toTypeName reports Nullable and `k IS NULL` is 1 in the TOTALS row), not only
-- carrying a NULL value at runtime. GROUP BY ALL keys are expanded after the
-- nullable-key registration normally runs, so this guards that expansion order.
SELECT number AS k, toTypeName(k), k IS NULL
FROM numbers(3)
GROUP BY ALL
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;

-- The wrapping subquery resolves the outer `k` against the inner Nullable type,
-- so `WHERE k IS NULL` selects the TOTALS row. With GROUP BY ALL.
SELECT k, toTypeName(k)
FROM
(
    SELECT number AS k
    FROM numbers(3)
    GROUP BY ALL
        WITH TOTALS
)
WHERE k IS NULL
SETTINGS group_by_use_nulls = 1;

-- The GROUP BY ALL expand-before-resolve step also runs for WITH ROLLUP/CUBE
-- (scope.group_by_use_nulls is true for those too), so the key must be analyzed
-- as Nullable there as well: toTypeName reports Nullable and `k IS NULL` is 1 in
-- the summary row.
SELECT number AS k, toTypeName(k), k IS NULL
FROM numbers(3)
GROUP BY ALL
    WITH ROLLUP
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT number AS k, toTypeName(k), k IS NULL
FROM numbers(3)
GROUP BY ALL
    WITH CUBE
ORDER BY k
SETTINGS group_by_use_nulls = 1;

-- A wrapping subquery sees the GROUP BY ALL WITH ROLLUP key as Nullable, so
-- `WHERE k IS NULL` selects the summary row.
SELECT k, toTypeName(k)
FROM
(
    SELECT number AS k
    FROM numbers(3)
    GROUP BY ALL
        WITH ROLLUP
)
WHERE k IS NULL
SETTINGS group_by_use_nulls = 1;

-- An alias referenced from HAVING or QUALIFY resolves against the Nullable key,
-- so `toTypeName(k)` reports Nullable there as well; the pre-nullability
-- spelling therefore matches no grouped row.
SELECT number AS k, toTypeName(k) AS t, count()
FROM numbers(3)
GROUP BY ALL
    WITH TOTALS
HAVING t = 'Nullable(UInt64)'
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT number AS k, toTypeName(k) AS t, count()
FROM numbers(3)
GROUP BY ALL
    WITH TOTALS
HAVING t = 'UInt64'
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT number AS k, toTypeName(k) AS t, count() OVER () AS c
FROM numbers(3)
GROUP BY ALL
    WITH TOTALS
QUALIFY t = 'Nullable(UInt64)'
ORDER BY k
SETTINGS group_by_use_nulls = 1;

-- The keys must also be nullified when the aggregation header comes from remote shards: there
-- the initiator converts them after merging the shards' aggregation states, not after a local
-- aggregation. The group_by_use_nulls = 0 twin pins that the keys stay non-Nullable there.
SELECT number AS k, toTypeName(k), k IS NULL, sum(number) AS val
FROM remote('127.0.0.{2,3}', numbers(3))
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT number AS k, toTypeName(k), k IS NULL, sum(number) AS val
FROM remote('127.0.0.{2,3}', numbers(3))
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 0;

-- A key read through a subcolumn must still be nullified in the TOTALS row.
DROP TABLE IF EXISTS t_totals_subcolumns;
CREATE TABLE t_totals_subcolumns (tup Tuple(a UInt64, b Array(UInt64))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_totals_subcolumns SELECT (number % 2, range(number % 3)) FROM numbers(6);

SELECT tupleElement(tup, 'a') AS k, toTypeName(k), count()
FROM t_totals_subcolumns
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1, optimize_functions_to_subcolumns = 1;

DROP TABLE t_totals_subcolumns;

-- Keys whose types cannot be inside Nullable keep their types and default values in the TOTALS row.
SELECT [number] AS k, toTypeName(k), count()
FROM numbers(2)
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT map(number, number) AS k, toTypeName(k), count()
FROM numbers(2)
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;

SELECT toLowCardinality(toString(number)) AS k, toTypeName(k), k IS NULL, count()
FROM numbers(2)
GROUP BY k
    WITH TOTALS
ORDER BY k
SETTINGS group_by_use_nulls = 1;
