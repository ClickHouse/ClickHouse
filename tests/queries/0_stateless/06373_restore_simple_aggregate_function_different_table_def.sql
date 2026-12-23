-- RESTORE with allow_different_table_def refuses a table whose SimpleAggregateFunction functions differ from the backup's.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS dst_sum;

CREATE TABLE src (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO src VALUES (1, 10), (1, 20);
OPTIMIZE TABLE src FINAL;
BACKUP TABLE src TO Memory('b_src') FORMAT Null;

CREATE TABLE dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE src AS dst_max FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT count() FROM dst_max;

CREATE TABLE dst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k SETTINGS index_granularity = 4096;
RESTORE TABLE src AS dst_sum FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO dst_sum VALUES (1, 25);
OPTIMIZE TABLE dst_sum FINAL;
SELECT * FROM dst_sum;

DROP TABLE src;
DROP TABLE dst_max;
DROP TABLE dst_sum;
