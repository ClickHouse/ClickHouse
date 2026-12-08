-- The structure of a table function is a query-time schema: `FixedArray` is allowed there without `allow_experimental_fixed_array_type`.
SET allow_experimental_fixed_array_type = 0;

SELECT m, toTypeName(m) FROM format(CSV, 'm FixedArray(2, UInt8)', '"[1,2]"');
SELECT x FROM format(RowBinary, 'x FixedArray(3, UInt8)', unhex('010203'));
SELECT * FROM values('x FixedArray(2, UInt8)', [1, 2], [3, 4]);

-- A table column still requires the setting.
CREATE TABLE t_fixed_array_gate (x FixedArray(2, UInt8)) ENGINE = Memory; -- { serverError ILLEGAL_COLUMN }
