-- https://github.com/ClickHouse/ClickHouse/issues/143721

SET max_threads = 1, max_streams_for_union_step = 1, optimize_constant_columns_after_filter = 1, enable_adaptive_aggregator = 0;
SET max_rows_to_group_by = 1, group_by_overflow_mode = 'any';

SELECT x, count()
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
)
GROUP BY x
ORDER BY x
SETTINGS optimize_group_by_constant_keys = 1;

SELECT x, count()
FROM
(
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
    UNION ALL
    SELECT x FROM values('x UInt64', 2, 2, 0) WHERE x = 2
    UNION ALL
    SELECT x FROM values('x UInt64', 1, 1, 0) WHERE x = 1
)
GROUP BY x
ORDER BY x
SETTINGS optimize_group_by_constant_keys = 0;

SELECT s, count()
FROM
(
    SELECT s FROM values('s String', 'a', 'a', 'c') WHERE s = 'a'
    UNION ALL
    SELECT s FROM values('s String', 'b', 'b', 'c') WHERE s = 'b'
    UNION ALL
    SELECT s FROM values('s String', 'a', 'a', 'c') WHERE s = 'a'
)
GROUP BY s
ORDER BY s
SETTINGS optimize_group_by_constant_keys = 1;
