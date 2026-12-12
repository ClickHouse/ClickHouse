-- `uniq` and `uniq_v2` statistics count the distinct values of the rows of a block. A filtered `LowCardinality`
-- column keeps the dictionary of its source, and the values of a `Sparse` column start with the default value even
-- when no row has it: such dictionary entries and default values must not be counted.
-- The counts are small, so both statistics are exact here.

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET mutations_sync = 2;
-- Read each source table in one block, so that a filtered block keeps the dictionary of the whole source.
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536;

DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_lc;
DROP TABLE IF EXISTS t_lc_default;
DROP TABLE IF EXISTS t_lcn;
DROP TABLE IF EXISTS t_src_small;
DROP TABLE IF EXISTS t_most;
DROP TABLE IF EXISTS t_most_nullable;
DROP TABLE IF EXISTS t_mv_src;
DROP TABLE IF EXISTS t_mv_dst;
DROP TABLE IF EXISTS t_mv;
DROP TABLE IF EXISTS t_sparse_src;
DROP TABLE IF EXISTS t_sparse;

CREATE TABLE t_src (id UInt64, s LowCardinality(String), ns LowCardinality(Nullable(String)))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';

-- Every value is distinct, except for the default value '' in `s` and `ns` and NULL in `ns`.
INSERT INTO t_src
SELECT number, if(number % 1000 = 1, '', toString(number)), multiIf(number % 1000 = 0, NULL, number % 1000 = 1, '', toString(number))
FROM numbers(5000);

SELECT 'LowCardinality(String)';

CREATE TABLE t_lc (u LowCardinality(String) STATISTICS(uniq), v2 LowCardinality(String) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

SYSTEM STOP MERGES t_lc;
INSERT INTO t_lc SELECT s, s FROM t_src WHERE s IN ('2', '3', '4');
INSERT INTO t_lc SELECT s, s FROM t_src WHERE s IN ('4', '5');

-- Parts are told apart by their rows rather than by their names, which differ in a Replicated database.
SELECT rows, column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lc' AND active
ORDER BY rows DESC, column;

SELECT 'After OPTIMIZE TABLE ... FINAL';
SYSTEM START MERGES t_lc;
OPTIMIZE TABLE t_lc FINAL;

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lc' AND active
ORDER BY column;

SELECT 'After MATERIALIZE STATISTICS';
ALTER TABLE t_lc MATERIALIZE STATISTICS u, v2;

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lc' AND active
ORDER BY column;

SELECT 'LowCardinality(String), the default value is counted when a row has it';

CREATE TABLE t_lc_default (u LowCardinality(String) STATISTICS(uniq), v2 LowCardinality(String) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

INSERT INTO t_lc_default SELECT s, s FROM t_src WHERE s IN ('', '2');

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lc_default' AND active
ORDER BY column;

SELECT 'LowCardinality(Nullable(String)), NULL is not counted';

CREATE TABLE t_lcn (u LowCardinality(Nullable(String)) STATISTICS(uniq), v2 LowCardinality(Nullable(String)) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

INSERT INTO t_lcn SELECT ns, ns FROM t_src WHERE ns IN ('2', '3', '4') OR ns IS NULL;

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lcn' AND active
ORDER BY column;

SELECT 'After MATERIALIZE STATISTICS';
ALTER TABLE t_lcn MATERIALIZE STATISTICS u, v2;

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lcn' AND active
ORDER BY column;

SELECT 'LowCardinality(Nullable(String)), the default value is counted when a row has it';
TRUNCATE TABLE t_lcn;
INSERT INTO t_lcn SELECT ns, ns FROM t_src WHERE ns IN ('', '2') OR ns IS NULL;

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_lcn' AND active
ORDER BY column;

SELECT 'A block that references most values of its dictionary';

-- The values are '0' to '9', and NULL instead of '0' in `ns`. The filter keeps most rows, so the block has more rows
-- than its dictionary has values, and drops the value '5' from the middle of the dictionary.
CREATE TABLE t_src_small (id UInt64, s LowCardinality(String), ns LowCardinality(Nullable(String)))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';

INSERT INTO t_src_small SELECT number, toString(number % 10), if(number % 10 = 0, NULL, toString(number % 10)) FROM numbers(1000);

CREATE TABLE t_most (u LowCardinality(String) STATISTICS(uniq), v2 LowCardinality(String) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';
CREATE TABLE t_most_nullable (u LowCardinality(Nullable(String)) STATISTICS(uniq), v2 LowCardinality(Nullable(String)) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

INSERT INTO t_most SELECT s, s FROM t_src_small WHERE s != '5';
INSERT INTO t_most_nullable SELECT ns, ns FROM t_src_small WHERE ns IS NULL OR ns != '5';

SELECT table, column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_most', 't_most_nullable') AND active
ORDER BY table, column;

SELECT 'Materialized view with a WHERE';

CREATE TABLE t_mv_src (s LowCardinality(String)) ENGINE = Null;
CREATE TABLE t_mv_dst (u LowCardinality(String) STATISTICS(uniq), v2 LowCardinality(String) STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';
CREATE MATERIALIZED VIEW t_mv TO t_mv_dst AS SELECT s AS u, s AS v2 FROM t_mv_src WHERE s IN ('2', '3');

INSERT INTO t_mv_src SELECT toString(number) FROM numbers(5000);

SELECT column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_mv_dst' AND active
ORDER BY column;

SELECT 'Sparse String';

-- 6 of 7 rows are the default value '', so the column is `Sparse`; the other values are '0', '7' and '14'. The period
-- is not 10, so that `compute_exact_num_defaults_for_sparse_columns = 0`, which checks every 10th row, sees the defaults.
CREATE TABLE t_sparse_src (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO t_sparse_src SELECT number, if(number % 7 = 0, toString(number % 21), '') FROM numbers(5000);

SELECT column, serialization_kind
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_sparse_src' AND active AND column = 's';

CREATE TABLE t_sparse (u String STATISTICS(uniq), v2 String STATISTICS(uniq_v2))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '';

SYSTEM STOP MERGES t_sparse;
-- No row of the filtered block has the default value.
INSERT INTO t_sparse SELECT s, s FROM t_sparse_src WHERE s != '';
INSERT INTO t_sparse SELECT s, s FROM t_sparse_src WHERE s IN ('', '7');

SELECT rows, column, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_sparse' AND active
ORDER BY rows, column;

DROP TABLE t_mv;
DROP TABLE t_mv_dst;
DROP TABLE t_mv_src;
DROP TABLE t_src;
DROP TABLE t_lc;
DROP TABLE t_lc_default;
DROP TABLE t_lcn;
DROP TABLE t_src_small;
DROP TABLE t_most;
DROP TABLE t_most_nullable;
DROP TABLE t_sparse_src;
DROP TABLE t_sparse;
