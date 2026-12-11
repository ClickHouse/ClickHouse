-- Tags: no-shared-merge-tree
-- Tag no-shared-merge-tree: it is implemented for `MergeTree` and `ReplicatedMergeTree` only.

-- A partition of a table can be attached or moved to a table with a different partition key
-- if all rows of the partition belong to one partition of the destination table,
-- which means that the partition key of the source table is more granular.
-- The partition of the destination table is found by the min-max index of the parts, the data is not read.

SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_daily;
DROP TABLE IF EXISTS t_monthly;
DROP TABLE IF EXISTS t_monthly_all;
DROP TABLE IF EXISTS t_monthly_moved;

SELECT 'Days to months: the functions of the partition key are monotonic in the range of time of a day';

CREATE TABLE t_daily (time DateTime('UTC'), id UInt64, value String) ENGINE = MergeTree PARTITION BY toDate(time) ORDER BY id;
CREATE TABLE t_monthly (time DateTime('UTC'), id UInt64, value String) ENGINE = MergeTree PARTITION BY toYYYYMM(time) ORDER BY id;
CREATE TABLE t_monthly_all AS t_monthly;
CREATE TABLE t_monthly_moved AS t_monthly;

-- Four days in two months, and two parts in the first day.
INSERT INTO t_daily SELECT toDateTime('2026-01-30 00:00:00', 'UTC') + number * 3600, number, toString(number) FROM numbers(96);
INSERT INTO t_daily SELECT toDateTime('2026-01-30 00:30:00', 'UTC') + number * 3600, 1000 + number, toString(number) FROM numbers(24);

-- The partition is a partition of the source table.
ALTER TABLE t_monthly ATTACH PARTITION '2026-01-30' FROM t_daily;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly GROUP BY _partition_id ORDER BY _partition_id;

ALTER TABLE t_monthly ATTACH PARTITION ID '20260201' FROM t_daily;
ALTER TABLE t_monthly ATTACH PARTITION ID '20260131' FROM t_daily;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly GROUP BY _partition_id ORDER BY _partition_id;
SELECT partition, sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 't_monthly' AND active GROUP BY partition ORDER BY partition;

-- The partition and the min-max index of the attached parts are used to skip the parts.
SELECT count() FROM t_monthly WHERE toYYYYMM(time) = 202601;
SELECT count() FROM t_monthly WHERE toYYYYMM(time) = 202602;
SELECT count() FROM t_monthly WHERE time >= '2026-01-31 00:00:00';
SELECT count() FROM t_monthly WHERE _partition_id = '202601';

-- A partition that does not exist in the source table.
ALTER TABLE t_monthly ATTACH PARTITION '2027-01-01' FROM t_daily;
SELECT count() FROM t_monthly;

-- The partition expression of the destination table is not a partition of the source table.
ALTER TABLE t_monthly ATTACH PARTITION 202601 FROM t_daily; -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'The parts of both tables are valid on disk';

ALTER TABLE t_monthly DETACH PARTITION 202601;
SELECT count() FROM t_monthly;
ALTER TABLE t_monthly ATTACH PARTITION 202601;
SELECT count() FROM t_monthly;
CHECK TABLE t_monthly;

ALTER TABLE t_daily DETACH PARTITION '2026-01-30';
ALTER TABLE t_daily ATTACH PARTITION '2026-01-30';
CHECK TABLE t_daily;
SELECT _partition_id, count() FROM t_daily GROUP BY _partition_id ORDER BY _partition_id;

OPTIMIZE TABLE t_monthly FINAL;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM (SELECT * FROM t_monthly EXCEPT SELECT * FROM t_daily);
SELECT count() FROM (SELECT * FROM t_daily WHERE toDate(time) != '2026-02-02' EXCEPT SELECT * FROM t_monthly);

SELECT 'All partitions';

ALTER TABLE t_monthly_all ATTACH PARTITION ALL FROM t_daily;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_all GROUP BY _partition_id ORDER BY _partition_id;
CHECK TABLE t_monthly_all;

SELECT 'MOVE PARTITION TO TABLE';

ALTER TABLE t_daily MOVE PARTITION '2026-02-02' TO TABLE t_monthly_moved;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_moved GROUP BY _partition_id ORDER BY _partition_id;
SELECT _partition_id, count() FROM t_daily GROUP BY _partition_id ORDER BY _partition_id;
CHECK TABLE t_monthly_moved;

SELECT 'REPLACE PARTITION requires the same partition key';

ALTER TABLE t_monthly REPLACE PARTITION 202601 FROM t_daily; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_monthly;

DROP TABLE t_daily;
DROP TABLE t_monthly;
DROP TABLE t_monthly_all;
DROP TABLE t_monthly_moved;


SELECT 'A single value of every column in the partition: any functions in the partition key';

DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_dst_hash;
DROP TABLE IF EXISTS t_dst_hash_ref;
DROP TABLE IF EXISTS t_dst_region;
DROP TABLE IF EXISTS t_dst_none;

CREATE TABLE t_src (date Date, region LowCardinality(String), key UInt64, value UInt64,
    INDEX idx value TYPE minmax, PROJECTION p (SELECT region, sum(value) GROUP BY region))
ENGINE = MergeTree PARTITION BY (date, region) ORDER BY key SETTINGS min_bytes_for_wide_part = 0;

CREATE TABLE t_dst_hash (date Date, region LowCardinality(String), key UInt64, value UInt64,
    INDEX idx value TYPE minmax, PROJECTION p (SELECT region, sum(value) GROUP BY region))
ENGINE = MergeTree PARTITION BY (toYYYYMM(date), cityHash64(region) % 4, length(region) + toDayOfWeek(date)) ORDER BY key SETTINGS min_bytes_for_wide_part = 0;

CREATE TABLE t_dst_hash_ref AS t_dst_hash;

CREATE TABLE t_dst_region (date Date, region LowCardinality(String), key UInt64, value UInt64,
    INDEX idx value TYPE minmax, PROJECTION p (SELECT region, sum(value) GROUP BY region))
ENGINE = MergeTree PARTITION BY region ORDER BY key SETTINGS min_bytes_for_wide_part = '10G';

CREATE TABLE t_dst_none (date Date, region LowCardinality(String), key UInt64, value UInt64,
    INDEX idx value TYPE minmax, PROJECTION p (SELECT region, sum(value) GROUP BY region))
ENGINE = MergeTree ORDER BY key SETTINGS min_bytes_for_wide_part = '10G';

INSERT INTO t_src SELECT toDate('2026-03-01') + number % 3, ['eu', 'us', 'asia'][number % 2 + 1 + number % 3 % 2], number, number * 10 FROM numbers(60);
INSERT INTO t_src SELECT toDate('2026-04-15'), 'eu', 100 + number, number FROM numbers(10);

SELECT _partition_id, count() FROM t_src GROUP BY _partition_id ORDER BY _partition_id;

ALTER TABLE t_dst_hash ATTACH PARTITION ALL FROM t_src;
INSERT INTO t_dst_hash_ref SELECT * FROM t_src;

-- The partitions are the same as the ones of the inserted data.
SELECT _partition_id, count(), sum(value) FROM t_dst_hash GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM (SELECT _partition_id, * FROM t_dst_hash EXCEPT SELECT _partition_id, * FROM t_dst_hash_ref);
SELECT count() FROM (SELECT _partition_id, * FROM t_dst_hash_ref EXCEPT SELECT _partition_id, * FROM t_dst_hash);
CHECK TABLE t_dst_hash;
SELECT region, sum(value) FROM t_dst_hash GROUP BY region ORDER BY region;

ALTER TABLE t_dst_region ATTACH PARTITION ('2026-03-02', 'us') FROM t_src;
ALTER TABLE t_dst_region ATTACH PARTITION ('2026-04-15', 'eu') FROM t_src;
SELECT _partition_id, count(), sum(value) FROM t_dst_region GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM t_dst_region WHERE region = 'us';
CHECK TABLE t_dst_region;

SELECT 'A table without a partition key accepts every partition';

ALTER TABLE t_dst_none ATTACH PARTITION ALL FROM t_src;
SELECT _partition_id, count(), sum(value) FROM t_dst_none GROUP BY _partition_id ORDER BY _partition_id;
CHECK TABLE t_dst_none;
OPTIMIZE TABLE t_dst_none FINAL;
SELECT count() FROM (SELECT * FROM t_dst_none EXCEPT SELECT * FROM t_src);
SELECT count() FROM (SELECT * FROM t_src EXCEPT SELECT * FROM t_dst_none);

-- It is not possible in the opposite direction: the table without a partition key has no min-max index.
ALTER TABLE t_dst_region ATTACH PARTITION tuple() FROM t_dst_none; -- { serverError BAD_ARGUMENTS }

CHECK TABLE t_src;

DROP TABLE t_src;
DROP TABLE t_dst_hash;
DROP TABLE t_dst_hash_ref;
DROP TABLE t_dst_region;
DROP TABLE t_dst_none;


SELECT 'The partition must belong to one partition of the destination table';

DROP TABLE IF EXISTS t_weekly;
DROP TABLE IF EXISTS t_by_month;
DROP TABLE IF EXISTS t_by_day;

CREATE TABLE t_weekly (date Date, x UInt64) ENGINE = MergeTree PARTITION BY toMonday(date) ORDER BY x;
CREATE TABLE t_by_month (date Date, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY x;
CREATE TABLE t_by_day (date Date, x UInt64) ENGINE = MergeTree PARTITION BY date ORDER BY x;

-- The week of 2026-01-26 is in two months, and the week of 2026-02-02 is in one.
INSERT INTO t_weekly VALUES ('2026-01-27', 1), ('2026-02-01', 2);
INSERT INTO t_weekly VALUES ('2026-02-03', 3), ('2026-02-08', 4);
INSERT INTO t_weekly VALUES ('2026-02-10', 5), ('2026-02-10', 6);

ALTER TABLE t_by_month ATTACH PARTITION '2026-01-26' FROM t_weekly; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_weekly MOVE PARTITION '2026-01-26' TO TABLE t_by_month; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_by_month ATTACH PARTITION ALL FROM t_weekly; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_by_month;

ALTER TABLE t_by_month ATTACH PARTITION '2026-02-02' FROM t_weekly;
SELECT _partition_id, count() FROM t_by_month GROUP BY _partition_id ORDER BY _partition_id;

-- What matters is the data of the partition, not the partition keys: a week with one day is a partition of days.
ALTER TABLE t_by_day ATTACH PARTITION '2026-02-02' FROM t_weekly; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_by_day ATTACH PARTITION '2026-02-09' FROM t_weekly;
SELECT _partition_id, count() FROM t_by_day GROUP BY _partition_id ORDER BY _partition_id;

SELECT _partition_id, count() FROM t_weekly GROUP BY _partition_id ORDER BY _partition_id;

DROP TABLE t_weekly;
DROP TABLE t_by_month;
DROP TABLE t_by_day;


SELECT 'The cases when the partition is not found by the min-max index';

DROP TABLE IF EXISTS t_hundreds;
DROP TABLE IF EXISTS t_last_digit;
DROP TABLE IF EXISTS t_thousands;
DROP TABLE IF EXISTS t_other_column;

CREATE TABLE t_hundreds (x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY intDiv(x, 100) ORDER BY x;
CREATE TABLE t_last_digit (x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY x % 10 ORDER BY x;
CREATE TABLE t_thousands (x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY intDiv(x, 1000) ORDER BY x;
CREATE TABLE t_other_column (x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY y ORDER BY x;

INSERT INTO t_hundreds VALUES (100, 7), (110, 7), (190, 7);
INSERT INTO t_hundreds VALUES (250, 8);

-- All rows of the partition have the same last digit, but the function is not monotonic in the range of `x`.
ALTER TABLE t_last_digit ATTACH PARTITION 1 FROM t_hundreds; -- { serverError BAD_ARGUMENTS }
-- A single value of `x`.
ALTER TABLE t_last_digit ATTACH PARTITION 2 FROM t_hundreds;
SELECT _partition_id, count() FROM t_last_digit GROUP BY _partition_id ORDER BY _partition_id;

ALTER TABLE t_thousands ATTACH PARTITION ALL FROM t_hundreds;
SELECT _partition_id, count() FROM t_thousands GROUP BY _partition_id ORDER BY _partition_id;

-- The partition key of the source table does not use the column `y`, so there is no min-max index for it.
ALTER TABLE t_other_column ATTACH PARTITION 1 FROM t_hundreds; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_hundreds;
DROP TABLE t_last_digit;
DROP TABLE t_thousands;
DROP TABLE t_other_column;

SELECT 'Every expression of the partition key is checked separately';

DROP TABLE IF EXISTS t_day_region;
DROP TABLE IF EXISTS t_month_hash;
DROP TABLE IF EXISTS t_month_hash_ref;
DROP TABLE IF EXISTS t_concat;

CREATE TABLE t_day_region (time DateTime('UTC'), region String, x UInt64) ENGINE = MergeTree PARTITION BY (toDate(time), region) ORDER BY x;
CREATE TABLE t_month_hash (time DateTime('UTC'), region String, x UInt64) ENGINE = MergeTree PARTITION BY (toYYYYMM(time), cityHash64(region) % 4) ORDER BY x;
CREATE TABLE t_month_hash_ref AS t_month_hash;
CREATE TABLE t_concat (time DateTime('UTC'), region String, x UInt64) ENGINE = MergeTree PARTITION BY concat(region, toString(toYYYYMM(time))) ORDER BY x;

INSERT INTO t_day_region SELECT toDateTime('2026-06-29 00:00:00', 'UTC') + number * 3600, ['eu', 'us', 'asia'][number % 3 + 1], number FROM numbers(96);

-- `time` has many values in a partition, and its function is monotonic. `region` has one value, and its functions are not.
ALTER TABLE t_month_hash ATTACH PARTITION ALL FROM t_day_region;
INSERT INTO t_month_hash_ref SELECT * FROM t_day_region;
SELECT _partition_id, count() FROM t_month_hash GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM (SELECT _partition_id, * FROM t_month_hash EXCEPT SELECT _partition_id, * FROM t_month_hash_ref);
SELECT count() FROM (SELECT _partition_id, * FROM t_month_hash_ref EXCEPT SELECT _partition_id, * FROM t_month_hash);
CHECK TABLE t_month_hash;

-- One expression of both columns is not analyzed.
ALTER TABLE t_concat ATTACH PARTITION ('2026-06-29', 'eu') FROM t_day_region; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_day_region;
DROP TABLE t_month_hash;
DROP TABLE t_month_hash_ref;
DROP TABLE t_concat;

DROP TABLE IF EXISTS t_nullable;
DROP TABLE IF EXISTS t_nullable_month;
DROP TABLE IF EXISTS t_nullable_none;

CREATE TABLE t_nullable (date Nullable(Date), x UInt64) ENGINE = MergeTree PARTITION BY date ORDER BY x SETTINGS allow_nullable_key = 1;
CREATE TABLE t_nullable_month (date Nullable(Date), x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY x SETTINGS allow_nullable_key = 1;
CREATE TABLE t_nullable_none (date Nullable(Date), x UInt64) ENGINE = MergeTree ORDER BY x;

INSERT INTO t_nullable VALUES ('2026-05-05', 1), (NULL, 2), ('2026-05-06', 3);

-- The min-max index of a `Nullable` column is not used: a part that was written by an old version may not tell that it has NULL.
ALTER TABLE t_nullable_month ATTACH PARTITION '2026-05-05' FROM t_nullable; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_nullable_month ATTACH PARTITION NULL FROM t_nullable; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM t_nullable_month;

-- A table without a partition key does not need it.
ALTER TABLE t_nullable_none ATTACH PARTITION ALL FROM t_nullable;
SELECT * FROM t_nullable_none ORDER BY x;

DROP TABLE t_nullable;
DROP TABLE t_nullable_month;
DROP TABLE t_nullable_none;

DROP TABLE IF EXISTS t_float;
DROP TABLE IF EXISTS t_float_int;

-- The min-max index does not have NaN, so it does not tell the range of the values of a floating-point column.
CREATE TABLE t_float (f Float64, x UInt64) ENGINE = MergeTree PARTITION BY f ORDER BY x SETTINGS allow_floating_point_partition_key = 1;
CREATE TABLE t_float_int (f Float64, x UInt64) ENGINE = MergeTree PARTITION BY toInt64(f) ORDER BY x;

INSERT INTO t_float VALUES (1.5, 1);
ALTER TABLE t_float_int ATTACH PARTITION 1.5 FROM t_float; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_float;
DROP TABLE t_float_int;
