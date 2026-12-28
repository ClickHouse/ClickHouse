-- A 128-, 256- or 512-bit integer constant converts to the types a 64-bit integer converts to, so a
-- `bloom_filter` index and an `IN` set accept the constants that the comparison itself accepts.
DROP TABLE IF EXISTS t_wide_const;
CREATE TABLE t_wide_const
(
    d DateTime('UTC'), ip IPv4, e Enum8('a' = 1, 'b' = 2), dd Date, d32 Date32, tm Time,
    INDEX bf_d d TYPE bloom_filter GRANULARITY 1,
    INDEX bf_ip ip TYPE bloom_filter GRANULARITY 1,
    INDEX bf_e e TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_wide_const SELECT toDateTime(2, 'UTC'), toIPv4(2), 'b', toDate(2), toDate32(2), 2::Time;
INSERT INTO t_wide_const SELECT toDateTime(3, 'UTC'), toIPv4(3), 'a', toDate(3), toDate32(3), 3::Time;

SELECT 'DateTime, bloom_filter';
SELECT count() FROM t_wide_const WHERE d = toUInt512(2);
SELECT count() FROM t_wide_const WHERE d = toInt512(2);
SELECT count() FROM t_wide_const WHERE d = toUInt256(2);
SELECT count() FROM t_wide_const WHERE d = toInt256(2);
SELECT count() FROM t_wide_const WHERE d = toUInt128(2);
SELECT count() FROM t_wide_const WHERE d = toInt128(2);
SELECT count() FROM t_wide_const WHERE d = toUInt512(2) SETTINGS force_data_skipping_indices = 'bf_d';
SELECT count() FROM t_wide_const WHERE d = toUInt512(4294967298);
SELECT count() FROM t_wide_const WHERE d = toInt512(-1);
SELECT count() FROM t_wide_const WHERE (d, ip) = (toUInt128(2), toUInt128(2));

SELECT 'DateTime, IN';
SELECT count() FROM t_wide_const WHERE d IN (toUInt512(2), toUInt512(4294967299));
SELECT count() FROM t_wide_const WHERE d IN (toUInt512(4294967298), toUInt512(4294967299)); -- must not wrap to 2 and 3
SELECT count() FROM t_wide_const WHERE d NOT IN (toInt128(-1), toInt128(2));

SELECT 'IPv4 and Enum, bloom_filter';
SELECT count() FROM t_wide_const WHERE ip = toUInt256(2);
SELECT count() FROM t_wide_const WHERE e = toInt128(2);
-- `IPv4` is not comparable with a signed integer (`ip = toInt128(2)` is an error), so neither is an `IN` set of them.
SELECT count() FROM t_wide_const WHERE ip IN (toInt128(2), toInt128(5)); -- { serverError TYPE_MISMATCH }

SELECT 'IN for the other types';
SELECT count() FROM t_wide_const WHERE dd IN (toUInt128(2), toUInt128(100000));
SELECT count() FROM t_wide_const WHERE d32 IN (toInt256(2), toInt256(-100000000));
SELECT count() FROM t_wide_const WHERE tm IN (toUInt512(2), toUInt512(4294967298));
SELECT count() FROM t_wide_const WHERE ip IN (toUInt128(2), toUInt128(4294967298));
SELECT count() FROM t_wide_const WHERE e IN (toUInt256(1), toUInt256(2));

SELECT 'Time range';
SELECT toInt32(c) FROM values('c Time', toUInt128(3599999), toInt256(-3599999));
SELECT c FROM values('c Time', toUInt512(3600000)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT c FROM values('c Time', toInt128(-3600000)); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'Enum INSERT';
INSERT INTO t_wide_const (d, e) VALUES (toDateTime(4, 'UTC'), toUInt128(2));
SELECT count() FROM t_wide_const WHERE e = 'b';

DROP TABLE t_wide_const;
