-- https://github.com/ClickHouse/ClickHouse/issues/144893
-- Each branch of the UNION ALL gives a block with one constant key. A key that is new after max_rows_to_group_by is
-- reached is dropped, or goes to the overflow row with WITH TOTALS; a key that is already known still gets its rows.

SET max_threads = 1, max_streams_for_union_step = 1, optimize_constant_columns_after_filter = 1, enable_adaptive_aggregator = 0;
SET max_rows_to_group_by = 1, group_by_overflow_mode = 'any';
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT 'sum';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
)
GROUP BY x ORDER BY x
SETTINGS optimize_group_by_constant_keys = 1;

SELECT 'sum, no constant keys optimization';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
)
GROUP BY x ORDER BY x
SETTINGS optimize_group_by_constant_keys = 0;

SELECT 'sum, compile_aggregate_expressions = 1';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
)
GROUP BY x ORDER BY x
SETTINGS optimize_group_by_constant_keys = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT 'String key';
SELECT s, sum(length(s))
FROM
(
    SELECT s FROM values('s String', 'a', 'a', 'z') WHERE s = 'a'
    UNION ALL
    SELECT s FROM values('s String', 'b', 'b', 'z') WHERE s = 'b'
    UNION ALL
    SELECT s FROM values('s String', 'c', 'c', 'z') WHERE s = 'c'
)
GROUP BY s ORDER BY s
SETTINGS optimize_group_by_constant_keys = 1;

SELECT 'WITH TOTALS, before_having';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
)
GROUP BY x WITH TOTALS ORDER BY x
SETTINGS totals_mode = 'before_having', optimize_group_by_constant_keys = 1;

SELECT 'WITH TOTALS, before_having, no constant keys optimization';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
)
GROUP BY x WITH TOTALS ORDER BY x
SETTINGS totals_mode = 'before_having', optimize_group_by_constant_keys = 0;

SELECT 'sum, a known key after the limit';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
    UNION ALL
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
)
GROUP BY x ORDER BY x
SETTINGS optimize_group_by_constant_keys = 1;

SELECT 'sum, a known key after the limit, no constant keys optimization';
SELECT x, sum(x)
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 3, 3, 0) WHERE x = 3
    UNION ALL
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
)
GROUP BY x ORDER BY x
SETTINGS optimize_group_by_constant_keys = 0;
