-- Constant `if` conditions wrapped in `toUInt8`, `toInt8` or `CAST(..., 'UInt8')` must be narrowed before choosing the branch.

DROP TABLE IF EXISTS t_ttl_to_uint8;
DROP TABLE IF EXISTS t_ttl_to_int8;
DROP TABLE IF EXISTS t_ttl_cast_uint8;

CREATE TABLE t_ttl_to_uint8 (d Date, d2 Date, a UInt8) ENGINE = MergeTree ORDER BY a TTL if(toUInt8(256), d, d2);
CREATE TABLE t_ttl_to_int8 (d Date, d2 Date, a UInt8) ENGINE = MergeTree ORDER BY a TTL if(toInt8(-256), d, d2);
CREATE TABLE t_ttl_cast_uint8 (d Date, d2 Date, a UInt8) ENGINE = MergeTree ORDER BY a TTL if(CAST(512, 'UInt8'), d, d2);

INSERT INTO t_ttl_to_uint8 VALUES ('2000-01-01', '2100-01-01', 1);
INSERT INTO t_ttl_to_int8 VALUES ('2000-01-01', '2100-01-01', 1);
INSERT INTO t_ttl_cast_uint8 VALUES ('2000-01-01', '2100-01-01', 1);

OPTIMIZE TABLE t_ttl_to_uint8 FINAL;
OPTIMIZE TABLE t_ttl_to_int8 FINAL;
OPTIMIZE TABLE t_ttl_cast_uint8 FINAL;

SELECT count() FROM t_ttl_to_uint8;
SELECT count() FROM t_ttl_to_int8;
SELECT count() FROM t_ttl_cast_uint8;

DROP TABLE t_ttl_to_uint8;
DROP TABLE t_ttl_to_int8;
DROP TABLE t_ttl_cast_uint8;
