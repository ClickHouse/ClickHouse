-- A NULL map byte is a predicate, not a value: any non-zero byte means NULL. Native input keeps the
-- bytes a sender wrote, so the NULL map of the condition `c` holds the bytes 0, 1 and 2, while the
-- nested value is 1 in every row. A row with the byte 2 is NULL just as a row with the byte 1,
-- so `multiIf` must not choose the branch of such a condition.

SET optimize_if_transform_strings_to_enum = 0;
SET compile_expressions = 0;

CREATE TABLE t_cond (number UInt8, c Nullable(UInt8)) ENGINE = Memory;
INSERT INTO t_cond SELECT * FROM format(Native, concat('\x02\x03', '\x06number\x05UInt8', '\x00\x01\x02',
    '\x01c\x0fNullable(UInt8)', '\x00\x01\x02', '\x01\x01\x01'));

-- The NULL map bytes of the condition.
SELECT number, c.null FROM t_cond ORDER BY number;

-- Constant string branches, with a `String` result and with a `LowCardinality(String)` result.
SELECT number, toTypeName(result), multiIf(c, 'first', number = 100, 'second', 'else') AS result
FROM t_cond ORDER BY number
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 0;

SELECT number, toTypeName(result), multiIf(c, 'first', number = 100, 'second', 'else') AS result
FROM t_cond ORDER BY number
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1;

-- Numeric branches.
SELECT number, multiIf(c, 1, number = 100, 2, 3) AS result
FROM t_cond ORDER BY number;

-- Non-constant string branches.
SELECT number, multiIf(c, materialize('first'), number = 100, 'second', 'else') AS result
FROM t_cond ORDER BY number;
