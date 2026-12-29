-- Any nonzero byte of the null map of a `Nullable` column is `NULL`, and `Native` input can give a byte other than 1.
-- With `transform_null_in`, the fingerprint of a tuple keeps one bit for the flag, so such a byte must not reach the
-- bit of the column before it, in the keys of the set or in a probe.

SET enable_adaptive_set = 1, max_threads = 1, transform_null_in = 1;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

DROP TABLE IF EXISTS t_null_flag;
CREATE TABLE t_null_flag (a UInt8, b Nullable(UInt8)) ENGINE = Memory;

-- One row (0, NULL) whose byte of the null map is 2.
INSERT INTO t_null_flag SELECT a, b FROM format('Native', 'a UInt8, b Nullable(UInt8)', unhex('020101610555496e74380001620f4e756c6c61626c652855496e7438290200'));

-- The set of that row has (0, NULL), and not (1, 0).
SELECT number, (toUInt8(number), if(number = 0, NULL, toUInt8(0))) IN (SELECT a, b FROM t_null_flag) FROM numbers(3);

-- That row as a probe is not (1, 0).
SELECT (a, b) IN (SELECT toUInt8(number + 1), toNullable(toUInt8(number)) FROM numbers(2)) FROM t_null_flag;

DROP TABLE t_null_flag;
