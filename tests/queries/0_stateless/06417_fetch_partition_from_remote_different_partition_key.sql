-- ALTER TABLE ... ATTACH PARTITION ... FROM remote(...) into a table with another partition key:
-- it works if the partition key of the source table is more granular, so that all rows of a data part
-- belong to one partition of the destination table.

DROP TABLE IF EXISTS fetch_by_day;
DROP TABLE IF EXISTS fetch_by_month;
DROP TABLE IF EXISTS fetch_unpartitioned;
DROP TABLE IF EXISTS fetch_by_month_src;
DROP TABLE IF EXISTS fetch_by_day_dst;
DROP TABLE IF EXISTS fetch_by_key;

CREATE TABLE fetch_by_day (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY d ORDER BY k;
CREATE TABLE fetch_by_month (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_unpartitioned (d Date, k UInt64, s String) ENGINE = MergeTree ORDER BY k;

INSERT INTO fetch_by_day SELECT toDate('2026-11-29') + number % 4, number, toString(number) FROM numbers(1000);

SELECT 'a day to the partition of its month';
ALTER TABLE fetch_by_month ATTACH PARTITION '2026-11-30' FROM remote('127.0.0.1', currentDatabase(), fetch_by_day);
SELECT _partition_id, min(d), max(d), count() FROM fetch_by_month GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'the partition of the day can be named by its ID';
ALTER TABLE fetch_by_month ATTACH PARTITION ID '20261201' FROM remote('127.0.0.1', currentDatabase(), fetch_by_day);
SELECT _partition_id, min(d), max(d), count() FROM fetch_by_month GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'all days: every day to its month';
TRUNCATE TABLE fetch_by_month;
ALTER TABLE fetch_by_month ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_by_day);
SELECT _partition_id, min(d), max(d), count() FROM fetch_by_month GROUP BY _partition_id ORDER BY _partition_id;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_by_day) = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_by_month);

SELECT 'the partitions are pruned by the new key';
SELECT count() FROM fetch_by_month WHERE toYYYYMM(d) = 202612;
SELECT count() FROM fetch_by_month WHERE d = '2026-11-29';

SELECT 'to a table without a partition key';
ALTER TABLE fetch_unpartitioned ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_by_day);
SELECT _partition_id, min(d), max(d), count() FROM fetch_unpartitioned GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'the data parts can be merged and read after that';
OPTIMIZE TABLE fetch_by_month FINAL;
OPTIMIZE TABLE fetch_unpartitioned FINAL;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_by_day) = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_by_month);
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_by_day) = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_unpartitioned);

SELECT 'a month does not fit one day, unless all its rows are of one day';
CREATE TABLE fetch_by_month_src (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_by_day_dst (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY d ORDER BY k;
INSERT INTO fetch_by_month_src SELECT toDate('2026-11-01') + number % 30, number, toString(number) FROM numbers(1000);
INSERT INTO fetch_by_month_src SELECT toDate('2026-12-05'), number, toString(number) FROM numbers(100);
ALTER TABLE fetch_by_day_dst ATTACH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_by_month_src); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM fetch_by_day_dst;
ALTER TABLE fetch_by_day_dst ATTACH PARTITION 202612 FROM remote('127.0.0.1', currentDatabase(), fetch_by_month_src);
SELECT _partition_id, min(d), max(d), count() FROM fetch_by_day_dst GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'a partition key with a column that the source does not partition by';
CREATE TABLE fetch_by_key (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY k % 10 ORDER BY k;
ALTER TABLE fetch_by_key ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_by_day); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM fetch_by_key;

-- `FETCH` also uses the source partition expression and stages parts under the destination ID.
TRUNCATE TABLE fetch_by_month;
ALTER TABLE fetch_by_month FETCH PARTITION '2026-11-30' FROM remote('127.0.0.1', currentDatabase(), fetch_by_day);
SELECT DISTINCT partition_id FROM system.detached_parts WHERE database = currentDatabase() AND table = 'fetch_by_month';
ALTER TABLE fetch_by_month ATTACH PARTITION 202611;
SELECT _partition_id, min(d), max(d), count() FROM fetch_by_month GROUP BY _partition_id;

DROP TABLE fetch_by_day;
DROP TABLE fetch_by_month;
DROP TABLE fetch_unpartitioned;
DROP TABLE fetch_by_month_src;
DROP TABLE fetch_by_day_dst;
DROP TABLE fetch_by_key;
