-- The 512-bit types in `MergeTree` tables: keys, indexes, statistics, codecs, mutations and `ALTER`, and in dictionaries.

-- The names of the columns in the `Vertical` format are not cut, so that the output is easy to read.
SET output_format_pretty_max_column_name_width_cut_to = 0;

DROP TABLE IF EXISTS t_wide_mt;
DROP TABLE IF EXISTS t_wide_mt_partitioned;
DROP TABLE IF EXISTS t_wide_mt_decimal_key;
DROP DICTIONARY IF EXISTS d_wide;
DROP TABLE IF EXISTS t_wide_dict_source;

CREATE TABLE t_wide_mt
(
    k UInt512,
    i Int512 CODEC(ZSTD),
    d Decimal(153, 100) CODEC(GCD, LZ4),
    n Nullable(Int512),
    lc LowCardinality(UInt512),
    a Array(Int512),
    INDEX idx_minmax i TYPE minmax GRANULARITY 1,
    INDEX idx_set d TYPE set(100) GRANULARITY 1,
    INDEX idx_bloom i TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 100, min_bytes_for_wide_part = 0, allow_suspicious_low_cardinality_types = 1;

INSERT INTO t_wide_mt
SELECT
    bitShiftLeft(toUInt512(1), 400) + number,
    (bitShiftLeft(toInt512(1), 300) + number) * if(number % 2 = 0, 1, -1),
    CAST(concat(toString(number % 10), '.', repeat('0', 99), '5') AS Decimal(153, 100)),
    if(number % 3 = 0, NULL, toInt512(number)),
    number % 4,
    [toInt512(number), -toInt512(number)]
FROM numbers(1000);

SELECT '-- reading';
SELECT count(), sum(i), min(k) - bitShiftLeft(toUInt512(1), 400), max(k) - bitShiftLeft(toUInt512(1), 400), sum(d), count(n), sum(lc), sum(arraySum(a)) FROM t_wide_mt FORMAT Vertical;
SELECT k - bitShiftLeft(toUInt512(1), 400), i + bitShiftLeft(toInt512(1), 300), d, n, lc, a FROM t_wide_mt WHERE k = bitShiftLeft(toUInt512(1), 400) + 501;

SELECT '-- the primary key';
SELECT count() FROM t_wide_mt WHERE k >= bitShiftLeft(toUInt512(1), 400) + 990;
SELECT count() FROM t_wide_mt WHERE k BETWEEN bitShiftLeft(toUInt512(1), 400) + 100 AND bitShiftLeft(toUInt512(1), 400) + 199;
SELECT count() FROM t_wide_mt WHERE k IN (bitShiftLeft(toUInt512(1), 400) + 5, bitShiftLeft(toUInt512(1), 400) + 905, 7);
-- Only a tenth of the granules is read for a point lookup.
SELECT sum(rows) < 300 FROM (EXPLAIN ESTIMATE SELECT count() FROM t_wide_mt WHERE k = bitShiftLeft(toUInt512(1), 400) + 501);

SELECT '-- skip indexes';
SELECT count() FROM t_wide_mt WHERE i = bitShiftLeft(toInt512(1), 300) + 500 SETTINGS force_data_skipping_indices = 'idx_minmax';
SELECT count() FROM t_wide_mt WHERE d = CAST(concat('3.', repeat('0', 99), '5') AS Decimal(153, 100)) SETTINGS force_data_skipping_indices = 'idx_set';
SELECT count() FROM t_wide_mt WHERE i IN (bitShiftLeft(toInt512(1), 300) + 2, -bitShiftLeft(toInt512(1), 300) - 3) SETTINGS force_data_skipping_indices = 'idx_bloom';

SELECT '-- merges and mutations';
INSERT INTO t_wide_mt SELECT bitShiftLeft(toUInt512(1), 400) + number, toInt512(number), 0, NULL, 0, [] FROM numbers(1000, 100);
OPTIMIZE TABLE t_wide_mt FINAL;
SELECT count(), uniqExact(k), sum(i) FROM t_wide_mt;
ALTER TABLE t_wide_mt UPDATE i = i + 1 WHERE k >= bitShiftLeft(toUInt512(1), 400) + 1000 SETTINGS mutations_sync = 2;
ALTER TABLE t_wide_mt DELETE WHERE d = 0 AND i > 1050 SETTINGS mutations_sync = 2;
SELECT count(), sum(i) FROM t_wide_mt WHERE k >= bitShiftLeft(toUInt512(1), 400) + 1000;
DELETE FROM t_wide_mt WHERE k = bitShiftLeft(toUInt512(1), 400);
SELECT count() FROM t_wide_mt;

SELECT '-- ALTER of the type';
ALTER TABLE t_wide_mt ADD COLUMN w256 Int256 DEFAULT toInt256(i % 1000), ADD COLUMN d256 Decimal(76, 10) DEFAULT toDecimal256('1.5', 10);
ALTER TABLE t_wide_mt MODIFY COLUMN w256 Int512, MODIFY COLUMN d256 Decimal(153, 20) SETTINGS mutations_sync = 2;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_wide_mt' AND name IN ('w256', 'd256') ORDER BY name;
SELECT sum(w256), sum(d256) FROM t_wide_mt;
ALTER TABLE t_wide_mt MODIFY COLUMN w256 String SETTINGS mutations_sync = 2;
SELECT min(toInt512(w256)), max(toInt512(w256)) FROM t_wide_mt;

SELECT '-- codecs';
SELECT name, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_wide_mt' AND name IN ('i', 'd') ORDER BY name;
CREATE TABLE t_wide_mt_partitioned (x Int512 CODEC(Delta, LZ4)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

SELECT '-- the partition key and the sorting key';
CREATE TABLE t_wide_mt_partitioned (p Int512, d Decimal(153, 2), v UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY (d, p);
INSERT INTO t_wide_mt_partitioned SELECT (number % 3 - 1) * bitShiftLeft(toInt512(1), 400), toDecimal512(toString(number % 7), 2) / 4, number FROM numbers(100);
SELECT count(), uniqExact(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 't_wide_mt_partitioned' AND active;
-- The partition identifier is a hash of the value, as for the other wide integers. It is a part of the format on disk.
SELECT partition, partition_id FROM system.parts WHERE database = currentDatabase() AND table = 't_wide_mt_partitioned' AND active ORDER BY partition;
SELECT p, count(), sum(v), min(d), max(d) FROM t_wide_mt_partitioned GROUP BY p ORDER BY p;
SELECT count() FROM t_wide_mt_partitioned WHERE p = -bitShiftLeft(toInt512(1), 400) AND d < 1;
ALTER TABLE t_wide_mt_partitioned DROP PARTITION 0;
SELECT count() FROM t_wide_mt_partitioned;
ALTER TABLE t_wide_mt_partitioned DROP PARTITION '-2582249878086908589655919172003011874329705792829223512830659356540647622016841194629645353280137831435903171972747493376';
SELECT count() FROM t_wide_mt_partitioned;
SELECT d, count() FROM t_wide_mt_partitioned GROUP BY d ORDER BY d LIMIT 3;

SELECT '-- a key of UInt512 compared with a decimal';
CREATE TABLE t_wide_mt_decimal_key (k UInt512) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_wide_mt_decimal_key SELECT arrayJoin([toUInt512(5), toUInt512(11), bitShiftLeft(toUInt512(1), 511) + 1, bitNot(toUInt512(0))]);
SELECT count() FROM t_wide_mt_decimal_key WHERE k > toDecimal64('10.5', 2);
SELECT count() FROM t_wide_mt_decimal_key WHERE k < toDecimal64('10.5', 2);
SELECT count() FROM t_wide_mt_decimal_key WHERE k >= toDecimal512('11', 100);
SELECT count() FROM t_wide_mt_decimal_key WHERE k = toDecimal32('11', 0);
SELECT count() FROM t_wide_mt_decimal_key WHERE toDecimal256('5.5', 30) < k;
SELECT count() FROM t_wide_mt_decimal_key WHERE k <= toDecimal512('5', 150);
SELECT count() FROM t_wide_mt_decimal_key WHERE k NOT IN (5, 11) AND k > toDecimal128('1e30', 0);

SELECT '-- dictionaries';
CREATE TABLE t_wide_dict_source (id UInt64, i Int512, u UInt512, d Decimal(153, 100)) ENGINE = Memory;
INSERT INTO t_wide_dict_source SELECT number, -bitShiftLeft(toInt512(1), 400) - number, bitShiftLeft(toUInt512(1), 500) + number, CAST(concat(toString(number), '.', repeat('0', 99), '1') AS Decimal(153, 100)) FROM numbers(10);
CREATE DICTIONARY d_wide (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_dict_source')) LAYOUT(HASHED()) LIFETIME(0);
SELECT dictGet('d_wide', 'i', toUInt64(3)) + bitShiftLeft(toInt512(1), 400), dictGet('d_wide', 'u', toUInt64(3)) - bitShiftLeft(toUInt512(1), 500), dictGet('d_wide', 'd', toUInt64(3));
SELECT dictGet('d_wide', 'i', toUInt64(100)), dictGet('d_wide', 'u', toUInt64(100)), dictGet('d_wide', 'd', toUInt64(100)), dictGetOrDefault('d_wide', 'i', toUInt64(100), toInt512(-7));
SELECT toTypeName(dictGet('d_wide', ('i', 'u', 'd'), toUInt64(1)));

DROP DICTIONARY d_wide;
DROP TABLE t_wide_dict_source;
DROP TABLE t_wide_mt;
DROP TABLE t_wide_mt_partitioned;
DROP TABLE t_wide_mt_decimal_key;
