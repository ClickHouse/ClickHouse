-- Tags: no-fasttest
-- no-fasttest: ORC is unavailable in fasttest builds.

SET engine_file_truncate_on_insert = 1;
SET input_format_orc_case_insensitive_column_matching = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_parent_case.orc', ORC)
SELECT tuple(tuple(toIPv6('2001:db8::1'), 7::UInt8))::Tuple(c Tuple(x IPv6, y UInt8)) AS s;

SELECT * FROM file(currentDatabase() || '_parent_case.orc', ORC, '`s.C.x` IPv6, `s.c.y` UInt8');
SELECT * FROM file(currentDatabase() || '_parent_case.orc', ORC, '`s.c.y` UInt8, `s.C.x` IPv6');

-- Exact siblings must retain separate hints.
INSERT INTO FUNCTION file(currentDatabase() || '_exact_parents.orc', ORC)
SELECT tuple(tuple(toIPv6('2001:db8::2')), tuple(9::UInt8))::Tuple(CC Tuple(x IPv6), cc Tuple(y UInt8)) AS s;

SELECT * FROM file(currentDatabase() || '_exact_parents.orc', ORC, '`s.CC.x` IPv6, `s.cc.y` UInt8');

SELECT * FROM file(currentDatabase() || '_exact_parents.orc', ORC, '`s.Cc.x` IPv6'); -- { serverError AMBIGUOUS_COLUMN_NAME }

-- A repeated child under one spelling and another request under the other spelling.
INSERT INTO FUNCTION file(currentDatabase() || '_deep_parent.orc', ORC)
SELECT tuple(tuple(tuple(toIPv6('2001:db8::3'), 8::UInt8), 7::UInt8))
    ::Tuple(c Tuple(a Tuple(x IPv6, z UInt8), y UInt8)) AS s;

SELECT * FROM file(currentDatabase() || '_deep_parent.orc', ORC,
    '`s.C.a.x` IPv6, `s.C.a.z` UInt8, `s.c.y` UInt8');

-- Both intermediate levels need to combine hints under the same root.
SELECT * FROM file(currentDatabase() || '_deep_parent.orc', ORC,
    '`s.C.A.x` IPv6, `s.c.a.z` UInt8, `s.c.y` UInt8');

-- The timestamp is outside the range of the default nanosecond scale.
INSERT INTO FUNCTION file(currentDatabase() || '_timestamp_parent.orc', ORC)
SELECT tuple(tuple(toDateTime64('2290-01-01 12:34:56.123', 3, 'UTC'), 7::UInt8))
    ::Tuple(c Tuple(x DateTime64(3, 'UTC'), y UInt8)) AS s;

SELECT * FROM file(currentDatabase() || '_timestamp_parent.orc', ORC,
    '`s.C.x` DateTime64(3, \'UTC\'), `s.c.y` UInt8');
