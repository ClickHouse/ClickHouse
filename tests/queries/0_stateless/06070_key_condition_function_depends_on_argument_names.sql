-- Index analysis must not match an expression with a function whose result depends on the names of its arguments.
-- `formatRow` writes the names of the argument columns for some formats, and these names are not the same
-- for the same expression in a query and in a table key (e.g. `toUInt8(1)` and `1`). Each query must return
-- the same result as without the index.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_pk;
DROP TABLE IF EXISTS t_skip;
DROP TABLE IF EXISTS t_proj;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(formatRowNoNewline('TabSeparatedWithNames', x, toUInt128(1))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk TabSeparatedWithNames, spelling', count() FROM t_pk
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt128('1')) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt128('1')) FROM t_pk WHERE x = 1);
SELECT 'pk TabSeparatedWithNames, same expression', count() FROM t_pk
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt128(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt128(1)) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(formatRowNoNewline('TabSeparatedWithNames', x, 1)) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk TabSeparatedWithNames, same type', count() FROM t_pk
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(formatRowNoNewline('RowBinary', x, toNullable(1))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk RowBinary, Nullable', count() FROM t_pk
WHERE formatRowNoNewline('RowBinary', x, 1) = (SELECT formatRowNoNewline('RowBinary', x, 1) FROM t_pk WHERE x = 1);
SELECT 'pk RowBinary, Nullable, IN', count() FROM t_pk
WHERE formatRowNoNewline('RowBinary', x, 1) IN (SELECT formatRowNoNewline('RowBinary', x, 1) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY formatRowNoNewline('TabSeparatedWithNames', x, 1) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk key column', count() FROM t_pk
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM t_pk WHERE x = 1);
DROP TABLE t_pk;

-- An array literal with more than 100 elements is named by the hash of its column, which is not its name in the key.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100]) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk large array', count() FROM t_pk
WHERE cityHash64(x, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100]) = cityHash64(toUInt64(1), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100]);
DROP TABLE t_pk;

CREATE TABLE t_skip
(
    x UInt64,
    INDEX i_set formatRowNoNewline('TabSeparatedWithNames', x, 1) TYPE set(0) GRANULARITY 1,
    INDEX i_minmax formatRowNoNewline('TabSeparatedWithNames', x, 1) TYPE minmax GRANULARITY 1,
    INDEX i_bloom formatRowNoNewline('TabSeparatedWithNames', x, 1) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_skip SELECT number FROM numbers(1000);

SELECT 'set', count() FROM t_skip
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM t_skip WHERE x = 1)
SETTINGS ignore_data_skipping_indices = 'i_minmax,i_bloom';
SELECT 'minmax', count() FROM t_skip
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM t_skip WHERE x = 1)
SETTINGS ignore_data_skipping_indices = 'i_set,i_bloom';
SELECT 'bloom_filter', count() FROM t_skip
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) = (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM t_skip WHERE x = 1)
SETTINGS ignore_data_skipping_indices = 'i_set,i_minmax';
DROP TABLE t_skip;

-- An aggregate projection must not be used for an expression that only has the same structure.
CREATE TABLE t_proj
(
    x UInt64,
    PROJECTION p (SELECT formatRowNoNewline('TabSeparatedWithNames', x, 1), count() GROUP BY formatRowNoNewline('TabSeparatedWithNames', x, 1))
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_proj SELECT number FROM numbers(10);
SELECT 'projection', formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) AS f, count() FROM t_proj
GROUP BY f ORDER BY f LIMIT 1 SETTINGS optimize_use_projections = 1;
DROP TABLE t_proj;

-- A lambda with only constant captures is folded into a constant, which holds its body.
CREATE TABLE t_skip
(
    a Array(UInt64),
    INDEX i_minmax arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, 1), a) TYPE minmax GRANULARITY 1,
    INDEX i_set arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, 1), a) TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_skip SELECT [number] FROM numbers(1000);
SELECT 'lambda minmax', count() FROM t_skip
WHERE arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, toUInt8(1)), a)
    = (SELECT arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, toUInt8(1)), a) FROM t_skip WHERE a = [1] SETTINGS use_skip_indexes = 0)
SETTINGS ignore_data_skipping_indices = 'i_set', use_skip_indexes_on_data_read = 0;
SELECT 'lambda set', count() FROM t_skip
WHERE arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, toUInt8(1)), a)
    = (SELECT arrayMap(y -> formatRowNoNewline('TabSeparatedWithNames', y, toUInt8(1)), a) FROM t_skip WHERE a = [1] SETTINGS use_skip_indexes = 0)
SETTINGS ignore_data_skipping_indices = 'i_minmax', use_skip_indexes_on_data_read = 0;
DROP TABLE t_skip;

-- The key is created without `enable_named_columns_in_function_tuple`, and the query uses it.
SET enable_named_columns_in_function_tuple = 0;
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY toJSONString(tuple(x)) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SET enable_named_columns_in_function_tuple = 1;
SELECT 'pk named tuple in query', count() FROM t_pk WHERE toJSONString(tuple(x)) = '{"x":1}';
SET enable_named_columns_in_function_tuple = 0;
SELECT 'pk unnamed tuple in query', count() FROM t_pk WHERE toJSONString(tuple(x)) = '[1]' SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

-- `RowBinary` does not write the names of the columns, so the key is still used.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(formatRowNoNewline('RowBinary', x, 1)) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk RowBinary', count() FROM t_pk
WHERE formatRowNoNewline('RowBinary', x, 1) = (SELECT formatRowNoNewline('RowBinary', x, 1) FROM t_pk WHERE x = 1 SETTINGS use_primary_key = 0);
-- `force_primary_key` is checked before the scalar subquery is calculated, so check the granules.
SELECT 'pk RowBinary uses key', toUInt64(extract(explain, 'Granules: (\\d+)/')) < 1000 FROM (
    EXPLAIN indexes = 1 SELECT count() FROM t_pk
    WHERE formatRowNoNewline('RowBinary', x, 1) = (SELECT formatRowNoNewline('RowBinary', x, 1) FROM t_pk WHERE x = 1 SETTINGS use_primary_key = 0))
WHERE explain LIKE '%Granules: %/%' LIMIT 1;
DROP TABLE t_pk;
