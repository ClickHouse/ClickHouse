-- A merge keeps the values of the columns that `skip_empty_columns_on_insert` omitted from the source parts.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_omitted_aggregating, t_omitted_key, t_omitted_ttl, t_omitted_replacing, t_omitted_coalescing, t_omitted_last_column;

SELECT '-- The type gets another default, then a merge';
CREATE TABLE t_omitted_aggregating (k UInt64, m SimpleAggregateFunction(min, Enum8('zero' = 0, 'one' = 1)))
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 1000000000;

INSERT INTO t_omitted_aggregating VALUES (1, 'zero');
ALTER TABLE t_omitted_aggregating MODIFY COLUMN m SimpleAggregateFunction(min, Enum8('neg' = -1, 'zero' = 0, 'one' = 1));
OPTIMIZE TABLE t_omitted_aggregating FINAL;
SELECT 'aggregating', k, m FROM t_omitted_aggregating;

CREATE TABLE t_omitted_key (k UInt64, m Enum8('zero' = 0, 'one' = 1))
ENGINE = MergeTree ORDER BY (k, m)
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_omitted_key VALUES (1, 'zero');
ALTER TABLE t_omitted_key MODIFY COLUMN m Enum8('neg' = -1, 'zero' = 0, 'one' = 1);
OPTIMIZE TABLE t_omitted_key FINAL;
SELECT 'key', k, m FROM t_omitted_key WHERE m = 'zero';

CREATE TABLE t_omitted_ttl (k UInt64, m Enum8('zero' = 0, 'one' = 1), d DateTime)
ENGINE = MergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_omitted_ttl VALUES (1, 'zero', '2020-01-01 00:00:00');
ALTER TABLE t_omitted_ttl MODIFY COLUMN m Enum8('neg' = -1, 'zero' = 0, 'one' = 1);
ALTER TABLE t_omitted_ttl MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE m = 'neg' SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_omitted_ttl FINAL;
SELECT 'ttl', k, m FROM t_omitted_ttl;

SELECT '-- A merge, then the column gets another default';
CREATE TABLE t_omitted_replacing (k UInt64, version UInt64, v UInt64)
ENGINE = ReplacingMergeTree(version) ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_omitted_replacing VALUES (1, 0, 5);
OPTIMIZE TABLE t_omitted_replacing FINAL;
SELECT 'stored', countIf(column = 'version') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_omitted_replacing' AND active;
ALTER TABLE t_omitted_replacing MODIFY COLUMN version UInt64 DEFAULT 42;
SELECT 'replacing', k, version, v FROM t_omitted_replacing;

CREATE TABLE t_omitted_coalescing (k UInt64, m Enum8('zero' = 0, 'one' = 1), v UInt64)
ENGINE = CoalescingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_omitted_coalescing VALUES (1, 'zero', 5);
OPTIMIZE TABLE t_omitted_coalescing FINAL;
ALTER TABLE t_omitted_coalescing MODIFY COLUMN m Enum8('neg' = -1, 'zero' = 0, 'one' = 1);
SELECT 'coalescing', k, m, v FROM t_omitted_coalescing;

SELECT '-- The omitted column is the only one that the merged part can keep';
CREATE TABLE t_omitted_last_column (a DateTime('UTC'), b UInt64)
ENGINE = MergeTree ORDER BY b
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_omitted_last_column VALUES ('2020-01-01 00:00:00', 0);
ALTER TABLE t_omitted_last_column MODIFY COLUMN a DateTime('UTC') TTL a + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_omitted_last_column FINAL;
ALTER TABLE t_omitted_last_column DETACH PARTITION tuple();
ALTER TABLE t_omitted_last_column ATTACH PARTITION tuple();
SELECT 'last_column', a, b FROM t_omitted_last_column;

DROP TABLE t_omitted_aggregating;
DROP TABLE t_omitted_key;
DROP TABLE t_omitted_ttl;
DROP TABLE t_omitted_replacing;
DROP TABLE t_omitted_coalescing;
DROP TABLE t_omitted_last_column;
