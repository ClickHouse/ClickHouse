-- Disable force_primary_key_reverse_order: Test checks how `TTL GROUP BY ... SET` keeps the part sorted by an ascending key, with output ordered by `_part_offset`
SET force_primary_key_reverse_order = 0;

-- `TTL GROUP BY ... SET` assigns a new value to a column the sorting key is calculated from, so the aggregated rows
-- may become out of order (https://github.com/ClickHouse/ClickHouse/issues/108514). Then the columns the sorting key
-- is calculated from are replaced in such a row with the values of the previous row, and the part stays sorted.
-- All rows are inserted in one part, so that the result does not depend on how many merges happen.
-- With `index_granularity = 1` every row is present in the primary index, which must correspond to the data.
-- The second `OPTIMIZE` merges the written part again: a debug build checks that the part is sorted.

SET alter_sync = 2;

DROP TABLE IF EXISTS t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (k Float64, ts DateTime('UTC'), v Float64)
ENGINE = MergeTree ORDER BY (k, toStartOfDay(ts))
TTL ts + toIntervalDay(1) GROUP BY k, toStartOfDay(ts) SET ts = max(ts) + INTERVAL 100 YEAR, k = max(v)
SETTINGS index_granularity = 1;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1.0, '2000-06-09 10:00:00', 96827), (1.0, '2000-06-10 10:00:00', 41302);
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- The second group gets `k` and `ts` of the first one';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;
SELECT '-- The primary index corresponds to the data';
SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ttl_group_by_set_sorting_key) WHERE rows_in_granule > 0 ORDER BY mark_number;

OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;
SELECT count() FROM t_ttl_group_by_set_sorting_key;

DROP TABLE t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (id String, ts DateTime('UTC'), value String)
ENGINE = MergeTree ORDER BY (id, toStartOfDay(ts))
TTL ts + toIntervalDay(1) GROUP BY id, toStartOfDay(ts) SET ts = max(ts) + INTERVAL 100 YEAR, id = max(value)
SETTINGS index_granularity = 1;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES ('pepe', '2000-06-09 10:00:00', 'zzz'), ('pepe', '2000-06-10 10:00:00', 'aaa'), ('pepe', '2000-06-11 10:00:00', 'mmm'), ('pepe', '2090-01-01 00:00:00', 'not expired');
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- Aggregated and non-expired rows after the first group get `id` and `ts` of the first group';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;
SELECT '-- The primary index corresponds to the data';
SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ttl_group_by_set_sorting_key) WHERE rows_in_granule > 0 ORDER BY mark_number;

OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;
SELECT count() FROM t_ttl_group_by_set_sorting_key;

DROP TABLE t_ttl_group_by_set_sorting_key;

-- A mutation calculates only the primary key, so `toStartOfDay(ts)` is not in its header and the algorithm calculates
-- the full sorting key itself. The aggregated row and the non-expired row have the same `id`, so the order is violated
-- only in `toStartOfDay(ts)`. TTL merges are stopped, so that the TTL is executed only by the mutation.

CREATE TABLE t_ttl_group_by_set_sorting_key (id String, ts DateTime('UTC'), value String)
ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, toStartOfDay(ts))
SETTINGS index_granularity = 1;

SYSTEM STOP TTL MERGES t_ttl_group_by_set_sorting_key;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES ('a', '2000-06-09 10:00:00', 'expired'), ('a', '2000-06-10 10:00:00', 'expired too'), ('a', '2090-01-01 00:00:00', 'not expired');
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL ts + toIntervalDay(1) GROUP BY id SET ts = max(ts) + INTERVAL 100 YEAR;

SELECT '-- The non-expired row gets `ts` of the aggregated row after MATERIALIZE TTL';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;
SELECT '-- The primary index corresponds to the data';
SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ttl_group_by_set_sorting_key) WHERE rows_in_granule > 0 ORDER BY mark_number;

SYSTEM START TTL MERGES t_ttl_group_by_set_sorting_key;
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;
SELECT count() FROM t_ttl_group_by_set_sorting_key;

DROP TABLE t_ttl_group_by_set_sorting_key;

-- The secondary indices are calculated after the TTL rewrites the data, so they correspond to the new part:
-- `toYYYYMM(ts)` of every row is the one of the aggregated row, not the one of the source part.

CREATE TABLE t_ttl_group_by_set_sorting_key
(
    id String,
    ts DateTime('UTC'),
    value String,
    INDEX idx_month toYYYYMM(ts) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, toStartOfDay(ts))
SETTINGS index_granularity = 1;

SYSTEM STOP TTL MERGES t_ttl_group_by_set_sorting_key;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES ('a', '2000-06-09 10:00:00', 'expired'), ('a', '2000-06-10 10:00:00', 'expired too'), ('a', '2090-01-01 00:00:00', 'not expired');
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL ts + toIntervalDay(1) GROUP BY id SET ts = max(ts) + INTERVAL 100 YEAR;

SELECT '-- The data after MATERIALIZE TTL';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;
SELECT '-- The skip index corresponds to the data: the rows are found by the rewritten value and not by the old one';
SELECT count() FROM t_ttl_group_by_set_sorting_key WHERE toYYYYMM(ts) = 210006;
SELECT count() FROM t_ttl_group_by_set_sorting_key WHERE toYYYYMM(ts) = 200006;
SELECT count() FROM t_ttl_group_by_set_sorting_key WHERE toYYYYMM(ts) = 209001;

DROP TABLE t_ttl_group_by_set_sorting_key;

-- A row that breaks the order gets every Array column of a flattened Nested in the sorting key from the previous row: they share array sizes.

CREATE TABLE t_ttl_group_by_set_sorting_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `x.c` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_max_block_size = 1, index_granularity = 1;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1, [1], [11], [21], 5), (1, [2], [12], [22], 6), (1, [3], [13], [23], 7), (1, [4], [14], [24], 8);
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL if(d < 7, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
GROUP BY k SET `n.a` = [max(d) * 100, max(d) * 100 + 1], `n.b` = [max(d), max(d)] SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- Wide part, the reference row in the previous block: `n.b` is taken from it together with `n.a`, `x.c` is not';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;

DROP TABLE t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1, [1, 1], [11, 11], 5), (2, [2], [22], 6);
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL if(k = 1, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
GROUP BY k SET k = max(k) + 4 SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- The order is broken in `k`, no Nested column is set';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;

DROP TABLE t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP TTL MERGES t_ttl_group_by_set_sorting_key;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1, [1], [11], 5), (1, [2], [12], 6), (1, [3], [13], 7);
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL if(d < 7, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
GROUP BY k SET `n.a` = [max(d) * 100, max(d) * 100 + 1], `n.b` = [max(d), max(d)] SETTINGS materialize_ttl_after_modify = 1, mutations_sync = 2;

SELECT '-- MATERIALIZE TTL';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;

DROP TABLE t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1, [1], [11], 5), (1, [2], [12], 6), (1, [3], [13], 7);
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL if(d < 7, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
GROUP BY k SET `n.a` = [max(d) * 100, max(d) * 100 + 1], `n.b` = [max(d), max(d)] SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- Compact part';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;

DROP TABLE t_ttl_group_by_set_sorting_key;

CREATE TABLE t_ttl_group_by_set_sorting_key (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY (k, `n.a`)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_ttl_group_by_set_sorting_key VALUES (1, [1], [11], 5), (1, [2], [12], 6), (1, [3], [13], 7);
ALTER TABLE t_ttl_group_by_set_sorting_key MODIFY TTL if(d < 7, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC'))
GROUP BY k SET `n.a` = [max(d) * 100, max(d) * 100 + 1], `n.b` = [max(d), max(d)] SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_group_by_set_sorting_key FINAL;

SELECT '-- Without share_nested_offsets the arrays are independent: only `n.a` is replaced';
SELECT * FROM t_ttl_group_by_set_sorting_key ORDER BY _part_offset;

DROP TABLE t_ttl_group_by_set_sorting_key;
