DROP TABLE IF EXISTS t_sort_cursor;
CREATE TABLE t_sort_cursor (n UInt64, f Nullable(Float64), u Nullable(UInt64), v UInt64, w Float32) ENGINE = MergeTree ORDER BY n SETTINGS index_granularity = 64;
INSERT INTO t_sort_cursor SELECT number,
    multiIf(number < 3000, toFloat64(number % 37), number % 7 = 0, NULL, number % 11 = 0, nan, number % 13 = 0, -inf, toFloat64(number % 50) - 25),
    if(number >= 3000 AND number % 5 = 0, NULL, number % 41),
    number % 43,
    if(number % 9 = 0, nan, toFloat32(number % 31))
FROM numbers(10000);

SELECT 'f asc nulls last', (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f ASC NULLS LAST SETTINGS max_block_size = 500, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0))
    = (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f ASC NULLS LAST SETTINGS max_block_size = 100000));
SELECT 'f asc nulls first', (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f ASC NULLS FIRST SETTINGS max_block_size = 7))
    = (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f ASC NULLS FIRST SETTINGS max_block_size = 100000));
SELECT 'f desc nulls last', (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f DESC NULLS LAST SETTINGS max_block_size = 500, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0))
    = (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f DESC NULLS LAST SETTINGS max_block_size = 100000));
SELECT 'f desc nulls first', (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f DESC NULLS FIRST SETTINGS max_block_size = 7))
    = (SELECT cityHash64(groupArray(ifNull(toString(f), 'NULL'))) FROM (SELECT f FROM t_sort_cursor ORDER BY f DESC NULLS FIRST SETTINGS max_block_size = 100000));
SELECT 'u asc', (SELECT cityHash64(groupArray(ifNull(toString(u), 'NULL'))) FROM (SELECT u FROM t_sort_cursor ORDER BY u ASC SETTINGS max_block_size = 7))
    = (SELECT cityHash64(groupArray(ifNull(toString(u), 'NULL'))) FROM (SELECT u FROM t_sort_cursor ORDER BY u ASC SETTINGS max_block_size = 100000));
SELECT 'u desc nulls first', (SELECT cityHash64(groupArray(ifNull(toString(u), 'NULL'))) FROM (SELECT u FROM t_sort_cursor ORDER BY u DESC NULLS FIRST SETTINGS max_block_size = 500, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0))
    = (SELECT cityHash64(groupArray(ifNull(toString(u), 'NULL'))) FROM (SELECT u FROM t_sort_cursor ORDER BY u DESC NULLS FIRST SETTINGS max_block_size = 100000));
SELECT 'v desc', (SELECT cityHash64(groupArray(toString(v))) FROM (SELECT v FROM t_sort_cursor ORDER BY v DESC SETTINGS max_block_size = 7))
    = (SELECT cityHash64(groupArray(toString(v))) FROM (SELECT v FROM t_sort_cursor ORDER BY v DESC SETTINGS max_block_size = 100000));
SELECT 'w asc', (SELECT cityHash64(groupArray(toString(w))) FROM (SELECT w FROM t_sort_cursor ORDER BY w ASC SETTINGS max_block_size = 500, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0))
    = (SELECT cityHash64(groupArray(toString(w))) FROM (SELECT w FROM t_sort_cursor ORDER BY w ASC SETTINGS max_block_size = 100000));
SELECT 'w desc', (SELECT cityHash64(groupArray(toString(w))) FROM (SELECT w FROM t_sort_cursor ORDER BY w DESC SETTINGS max_block_size = 7))
    = (SELECT cityHash64(groupArray(toString(w))) FROM (SELECT w FROM t_sort_cursor ORDER BY w DESC SETTINGS max_block_size = 100000));

DROP TABLE t_sort_cursor;
