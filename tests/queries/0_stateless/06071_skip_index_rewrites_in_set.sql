-- The alternative (analyzer-rewritten) form of a key must not match a filter with another `IN` set:
-- the name of a set in it does not identify its contents.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_in_set_pk;
DROP TABLE IF EXISTS t_in_set_part;
DROP TABLE IF EXISTS t_in_set_idx;

CREATE TABLE t_in_set_pk (x UInt64)
ENGINE = MergeTree ORDER BY multiIf(x IN (1, 2), 1, 0)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_in_set_pk SELECT number FROM numbers(100);

SELECT count() FROM t_in_set_pk WHERE multiIf(x IN (50, 51), 1, 0) = 1;
SELECT count() FROM t_in_set_pk WHERE multiIf(x IN (50, 51), 1, 0) = 1 SETTINGS use_primary_key = 0;
SELECT count() FROM t_in_set_pk WHERE multiIf(x IN (1, 2), 1, 0) = 1;

CREATE TABLE t_in_set_part (x UInt64)
ENGINE = MergeTree PARTITION BY multiIf(x IN (1, 2), 1, 0) ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_in_set_part SELECT number FROM numbers(100);

SELECT count() FROM t_in_set_part WHERE multiIf(x IN (50, 51), 1, 0) = 1;
SELECT count() FROM t_in_set_part WHERE multiIf(x IN (50, 51), 1, 0) = 1 SETTINGS use_partition_pruning = 0;

ALTER TABLE t_in_set_part DELETE WHERE multiIf(x IN (50, 51), 1, 0) = 1 SETTINGS mutations_sync = 2;
SELECT count() FROM t_in_set_part WHERE x IN (50, 51);

CREATE TABLE t_in_set_idx (x UInt64, INDEX i multiIf(x IN (1, 2), 1, 0) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_in_set_idx SELECT number FROM numbers(100);

SELECT count() FROM t_in_set_idx WHERE multiIf(x IN (50, 51), 1, 0) = 1;
SELECT count() FROM t_in_set_idx WHERE multiIf(x IN (50, 51), 1, 0) = 1 SETTINGS use_skip_indexes = 0;

DROP TABLE t_in_set_pk;
DROP TABLE t_in_set_part;
DROP TABLE t_in_set_idx;
