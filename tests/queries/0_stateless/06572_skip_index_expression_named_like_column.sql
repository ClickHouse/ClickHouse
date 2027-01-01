-- A skip index expression can have the name of a stored column. Writing the index must keep the values of that column,
-- and the index must describe the expression, not the column.

SET use_query_condition_cache = 0, mutations_sync = 2;

SELECT '-- the column is in the sorting key';
CREATE TABLE t_key (id UInt64, name String, `length(name)` UInt64, INDEX i length(name) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY (id, `length(name)`) SETTINGS index_granularity = 1, allow_suspicious_indices = 1;
INSERT INTO t_key VALUES (1, 'abcde', 1), (1, '', 2);
SELECT 'function', (SELECT count() FROM t_key WHERE length(name) = 5), (SELECT count() FROM t_key WHERE length(name) = 5 SETTINGS use_skip_indexes = 0);
INSERT INTO t_key VALUES (1, 'abc', 3), (1, 'a', 4);
OPTIMIZE TABLE t_key FINAL;
INSERT INTO t_key VALUES (1, 'abcd', 5);
OPTIMIZE TABLE t_key FINAL;
SELECT name, `length(name)` FROM t_key ORDER BY id, `length(name)`;
SELECT 'function', (SELECT count() FROM t_key WHERE length(name) = 5), (SELECT count() FROM t_key WHERE length(name) = 5 SETTINGS use_skip_indexes = 0);
SELECT 'column', (SELECT count() FROM t_key WHERE id = 1 AND `length(name)` = 2), (SELECT count() FROM t_key WHERE id = 1 AND `length(name)` = 2 SETTINGS use_skip_indexes = 0);
SELECT 'the index is used', count() > 0
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_key WHERE length(name) = 5 SETTINGS use_skip_indexes_on_data_read = 0) WHERE explain ILIKE '%Granules: 1/%';

SELECT '-- SummingMergeTree, an index over two expressions';
CREATE TABLE t_summing (id UInt64, name String, `length(name)` UInt64, v Int64, INDEX i (length(name), v % 7) TYPE minmax GRANULARITY 1)
ENGINE = SummingMergeTree ORDER BY (id, `length(name)`) SETTINGS index_granularity = 1, allow_suspicious_indices = 1;
INSERT INTO t_summing VALUES (1, '', 9, 1), (1, 'abcde', 3, 1), (1, 'abcde', 3, 2);
INSERT INTO t_summing VALUES (1, 'abc', 5, 1);
OPTIMIZE TABLE t_summing FINAL;
INSERT INTO t_summing VALUES (1, 'abc', 5, 1);
OPTIMIZE TABLE t_summing FINAL;
SELECT name, `length(name)`, v FROM t_summing ORDER BY id, `length(name)`;
SELECT 'function', (SELECT count() FROM t_summing WHERE length(name) = 5), (SELECT count() FROM t_summing WHERE length(name) = 5 SETTINGS use_skip_indexes = 0);

SELECT '-- no sorting key, a column of another type, both names in one index';
CREATE TABLE t_tuple (x Int32, `negate(x)` Int8, INDEX i negate(x) TYPE minmax GRANULARITY 1, INDEX j (negate(x), `negate(x)`) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, allow_suspicious_indices = 1;
INSERT INTO t_tuple VALUES (1, 10), (2, 20);
INSERT INTO t_tuple VALUES (3, 30);
OPTIMIZE TABLE t_tuple FINAL;
SELECT x, `negate(x)` FROM t_tuple ORDER BY x;
SELECT 'function', (SELECT count() FROM t_tuple WHERE negate(x) = -2), (SELECT count() FROM t_tuple WHERE negate(x) = -2 SETTINGS use_skip_indexes = 0);

SELECT '-- the name of a nested function, default settings';
CREATE TABLE t_nested (id UInt64, x String, `lower(x)` String, INDEX i upper(lower(x)) TYPE minmax GRANULARITY 1, INDEX j `lower(x)` TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_nested VALUES (1, 'Aa', 'q'), (2, 'Bb', 'r');
SELECT x, `lower(x)` FROM t_nested ORDER BY id;
SELECT 'function', (SELECT count() FROM t_nested WHERE upper(lower(x)) = 'AA'), (SELECT count() FROM t_nested WHERE upper(lower(x)) = 'AA' SETTINGS use_skip_indexes = 0);

SELECT '-- an index that reads no column';
CREATE TABLE t_no_source (x UInt64, `materialize(1)` UInt8, INDEX i materialize(1) + 1 TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_no_source SETTINGS materialize_skip_indexes_on_insert = 0 VALUES (1, 42), (2, 43);
ALTER TABLE t_no_source MATERIALIZE INDEX i;
SELECT 'the index is stored', data_uncompressed_bytes > 0 FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_no_source' AND name = 'i';
INSERT INTO t_no_source VALUES (3, 44);
OPTIMIZE TABLE t_no_source FINAL;
SELECT 'the index is stored', data_uncompressed_bytes > 0 FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_no_source' AND name = 'i';
SELECT x, `materialize(1)` FROM t_no_source ORDER BY x;

SELECT '-- text index';
CREATE TABLE t_text (id UInt64, x String, `lower(x)` String, INDEX i lower(x) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, allow_suspicious_indices = 1;
INSERT INTO t_text VALUES (1, 'Aa', 'q'), (2, 'Bb', 'r');
INSERT INTO t_text SETTINGS materialize_skip_indexes_on_insert = 0 VALUES (3, 'Cc', 's');
OPTIMIZE TABLE t_text FINAL;
SELECT x, `lower(x)` FROM t_text ORDER BY id;
SELECT 'function', (SELECT count() FROM t_text WHERE hasToken(lower(x), 'cc')), (SELECT count() FROM t_text WHERE hasToken(lower(x), 'cc') SETTINGS use_skip_indexes = 0);
SELECT 'the index is used', count() > 0
FROM (EXPLAIN indexes = 1 SELECT x FROM t_text WHERE hasToken(lower(x), 'cc') SETTINGS use_skip_indexes_on_data_read = 0) WHERE explain ILIKE '%Granules: 1/%';

SELECT '-- mutations of some columns and of the whole part';
CREATE TABLE t_mutation (id UInt64, name String, `length(name)` UInt64, INDEX i length(name) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, allow_suspicious_indices = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_mutation VALUES (1, 'abcde', 42), (2, 'ab', 43);
ALTER TABLE t_mutation UPDATE name = 'xyz', `length(name)` = 77 WHERE id = 1;
SELECT name, `length(name)` FROM t_mutation ORDER BY id;
ALTER TABLE t_mutation DELETE WHERE id = 2;
SELECT name, `length(name)` FROM t_mutation ORDER BY id;
SELECT 'function', (SELECT count() FROM t_mutation WHERE length(name) = 3), (SELECT count() FROM t_mutation WHERE length(name) = 3 SETTINGS use_skip_indexes = 0);

DROP TABLE t_key, t_summing, t_tuple, t_nested, t_no_source, t_text, t_mutation;
