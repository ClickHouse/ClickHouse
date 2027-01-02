-- With `aggregate_functions_skip_nan` the rows of a block are checked for NaN in chunks, and only the chunks with NaN
-- are filtered. Here the blocks have many chunks, and NaN values are at the borders of the chunks: the size of a chunk
-- is a power of two, so the rows with the numbers that are multiples of 8192 are the first rows of chunks:
-- https://github.com/ClickHouse/ClickHouse/issues/141658

-- The blocks must be larger than the chunks.
SET max_block_size = 100000;

DROP TABLE IF EXISTS t_skip_nan_chunks;

CREATE TABLE t_skip_nan_chunks
(
    id UInt32,
    k8 UInt8,
    k16 UInt16,
    x Float64,
    y Float64,
    n Nullable(Float64),
    c Float64
)
ENGINE = Memory;

-- `x`: NaN in the first row of a chunk, in the last row of a chunk, and in the last row of the block.
-- `y`: NaN in the last row of a chunk and in every row of several chunks in a row.
-- `n`: NaN in the rows around a border of two chunks, and NULL in every tenth row.
-- `c`: no NaN.
INSERT INTO t_skip_nan_chunks SELECT
    number,
    number % 3,
    number % 4,
    if(number IN (8192, 16383, 39999), nan, number % 100),
    if(number = 8191 OR (number >= 24576 AND number < 32768), nan, number % 7),
    multiIf(number % 10 = 3, NULL, number >= 16380 AND number < 16390, nan, number % 50),
    number % 11
FROM numbers(40000);

-- The second block has other keys as well, and NaN in other rows: `y` has it in every chunk.
INSERT INTO t_skip_nan_chunks SELECT
    40000 + number,
    number % 5,
    number % 8,
    if(number IN (0, 8191, 20000), nan, number % 100),
    if(number % 2 = 0, nan, number % 7),
    multiIf(number % 10 = 3, NULL, number = 16384, nan, number % 50),
    number % 11
FROM numbers(30000);

-- The blocks are read as they were inserted.
SELECT blockSize() AS size, count() FROM t_skip_nan_chunks GROUP BY size ORDER BY size;

SELECT '-- the expected results, calculated with conditions instead of the setting';
SELECT sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), minIf(x, NOT isNaN(x)), maxIf(x, NOT isNaN(x)), uniqExactIf(x, NOT isNaN(x)),
    sumIf(y, NOT isNaN(y)), countIf(NOT isNaN(y)), sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), sum(c),
    covarPopIf(x, y, NOT isNaN(x) AND NOT isNaN(y)), count()
FROM t_skip_nan_chunks;
SELECT k8, sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), minIf(x, NOT isNaN(x)), maxIf(x, NOT isNaN(x)), uniqExactIf(x, NOT isNaN(x)),
    sumIf(y, NOT isNaN(y)), countIf(NOT isNaN(y)), sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), sum(c),
    covarPopIf(x, y, NOT isNaN(x) AND NOT isNaN(y)), count()
FROM t_skip_nan_chunks GROUP BY k8 ORDER BY k8;
-- The first block has four keys, so the rows of the second block with other keys are not aggregated.
SELECT k16, sumIf(x, NOT isNaN(x)), countIf(NOT isNaN(x)), minIf(x, NOT isNaN(x)), maxIf(x, NOT isNaN(x)), uniqExactIf(x, NOT isNaN(x)),
    sumIf(y, NOT isNaN(y)), countIf(NOT isNaN(y)), sumIf(n, NOT isNaN(n)), countIf(n, NOT isNaN(n)), sum(c),
    covarPopIf(x, y, NOT isNaN(x) AND NOT isNaN(y)), count()
FROM t_skip_nan_chunks GROUP BY k16 ORDER BY k16
SETTINGS max_rows_to_group_by = 2, group_by_overflow_mode = 'any', max_threads = 1, compile_aggregate_expressions = 0;

SET aggregate_functions_skip_nan = 1;

SELECT '-- no keys';
SELECT sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks;

SELECT '-- window functions';
SELECT DISTINCT sum(x) OVER (), count(x) OVER (), min(x) OVER (), max(x) OVER (), uniqExact(x) OVER (),
    sum(y) OVER (), count(y) OVER (), sum(n) OVER (), count(n) OVER (), sum(c) OVER (), covarPop(x, y) OVER (), count() OVER ()
FROM t_skip_nan_chunks;

SELECT '-- a key of 8 bits';
SELECT k8, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY k8 ORDER BY k8 SETTINGS compile_aggregate_expressions = 0;

SELECT '-- keys in a hash table';
SELECT toUInt64(k8) AS key, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY key ORDER BY key SETTINGS compile_aggregate_expressions = 0;
SELECT toString(k8) AS key, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY key ORDER BY key SETTINGS compile_aggregate_expressions = 0;

SELECT '-- compiled aggregate functions';
SELECT toUInt64(k8) AS key, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY key ORDER BY key SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT '-- a limit of the number of keys';
SELECT k16, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY k16 ORDER BY k16
SETTINGS max_rows_to_group_by = 2, group_by_overflow_mode = 'any', max_threads = 1, compile_aggregate_expressions = 0;
SELECT k16, sum(x), count(x), min(x), max(x), uniqExact(x), sum(y), count(y), sum(n), count(n), sum(c), covarPop(x, y), count()
FROM t_skip_nan_chunks GROUP BY k16 ORDER BY k16
SETTINGS max_rows_to_group_by = 2, group_by_overflow_mode = 'any', max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

DROP TABLE t_skip_nan_chunks;
