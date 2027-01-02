-- Constant `NULL` condition (untyped or typed `Nullable(...)`) in `if` and 3-argument `multiIf`
-- is always false and folds to the `else` branch, dropping the unreachable `then` branch.
-- https://github.com/ClickHouse/ClickHouse/issues/139801

SET enable_analyzer = 1;
SET optimize_multiif_to_if = 1, optimize_if_chain_to_multiif = 0;

-- Dead window/sorting steps from the issue reproducers are eliminated.
SELECT
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT if(NULL, row_number() OVER (ORDER BY number), number) FROM numbers(2))),
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT multiIf(NULL, row_number() OVER (ORDER BY number), number) FROM numbers(2))),
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT multiIf(NULL, row_number() OVER (ORDER BY number), number) FROM numbers(2) SETTINGS optimize_multiif_to_if = 0)),
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT if(CAST(NULL, 'Nullable(UInt8)'), row_number() OVER (ORDER BY number), number) FROM numbers(2))),
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT if(CAST(NULL, 'Nullable(Bool)'), row_number() OVER (ORDER BY number), number) FROM numbers(2))),
    (SELECT countIf(explain LIKE '%Window%' OR explain LIKE '%Sorting%') FROM (EXPLAIN SELECT if(CAST(NULL, 'LowCardinality(Nullable(UInt8))'), row_number() OVER (ORDER BY number), number) FROM numbers(2) SETTINGS allow_suspicious_low_cardinality_types = 1));

EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(NULL, row_number() OVER (ORDER BY number), number) FROM numbers(2);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT multiIf(NULL, row_number() OVER (ORDER BY number), number) FROM numbers(2) SETTINGS optimize_multiif_to_if = 0;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(CAST(NULL, 'Nullable(UInt8)'), row_number() OVER (ORDER BY number), number) FROM numbers(2);

-- Values match execution with a non-constant NULL condition.
SELECT
    if(NULL, row_number() OVER (ORDER BY number), number),
    multiIf(NULL, row_number() OVER (ORDER BY number), number),
    if(CAST(NULL, 'Nullable(UInt8)'), row_number() OVER (ORDER BY number), number),
    if(materialize(NULL), row_number() OVER (ORDER BY number), number)
FROM numbers(3)
ORDER BY number;

-- Branches with aggregate functions or `arrayJoin` still decide the row count and are not dropped.
SELECT if(NULL, count(), toUInt64(0)) FROM numbers(3);
SELECT if(NULL, arrayJoin([1, 2]), toUInt8(0)) FROM numbers(2);

-- Aggregate `-If` combinator with `NULL` condition must not be removed.
SELECT uniqExactIf(number, NULL), uniqExactIf(number, CAST(NULL, 'Nullable(UInt8)')) FROM numbers(3);

-- `GROUP BY` with `ROLLUP` and `group_by_use_nulls = 1`.
SELECT if(NULL, toUInt64(0), number) AS k, toTypeName(k), count()
FROM numbers(2)
GROUP BY if(NULL, toUInt64(0), number) WITH ROLLUP
ORDER BY k NULLS LAST
SETTINGS group_by_use_nulls = 1;
