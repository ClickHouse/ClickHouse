-- A `Dynamic` value whose type has two streams with the same file name must not be written into a part.

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide;

CREATE TABLE t_compact (id UInt64, d Dynamic) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000, substream_naming_version = 'basic';

CREATE TABLE t_wide (id UInt64, d Dynamic) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'basic';

INSERT INTO t_compact SELECT 1, CAST('{"a":{"b":103}}', 'JSON(a Tuple(b UInt64), a.b UInt64)'); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_compact SELECT 2, CAST(tuple([tuple(1)], [2]), 'Tuple(a Nested(x UInt8), `a.x` Array(UInt8))'); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_compact SELECT 3, CAST('{"a":{"b":103}}', 'JSON(a Tuple(b UInt64))');
SELECT id, d, dynamicType(d) FROM t_compact ORDER BY id;

INSERT INTO t_wide SELECT 1, CAST('{"a":{"b":103}}', 'JSON(a Tuple(b UInt64), a.b UInt64)'); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_wide SELECT 2, CAST(tuple([tuple(1)], [2]), 'Tuple(a Nested(x UInt8), `a.x` Array(UInt8))'); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_wide SELECT 3, CAST('{"a":{"b":103}}', 'JSON(a Tuple(b UInt64))');
SELECT id, d, dynamicType(d) FROM t_wide ORDER BY id;

DROP TABLE t_compact;
DROP TABLE t_wide;
