-- RowBinary, Native and Buffers reject a number that is not an element of the `Enum` type of the column.
-- Each query that expects an error reads the value as its integer type, so that the stored number is printed if it is accepted.

SET check_conversion_from_numbers_to_enum = 1;
SET allow_suspicious_variant_types = 1;

SELECT 'RowBinary';
SELECT e FROM format(RowBinary, 'e Enum8(''a'' = 5, ''b'' = 6)', x'05');
SELECT CAST(e, 'Int8') FROM format(RowBinary, 'e Enum8(''a'' = 5, ''b'' = 6)', x'07'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(e, 'Int8') FROM format(RowBinary, 'e Enum8(''a'' = 5, ''b'' = 6)', x'04'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(e, 'Int8') FROM format(RowBinary, 'e Enum8(''a'' = 5, ''b'' = 6)', x'07') SETTINGS check_conversion_from_numbers_to_enum = 0;
SELECT e FROM format(RowBinary, 'e Enum8(''a'' = 1, ''c'' = 3)', x'03');
SELECT CAST(e, 'Int8') FROM format(RowBinary, 'e Enum8(''a'' = 1, ''c'' = 3)', x'02'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT e FROM format(RowBinary, 'e Enum16(''x'' = -1000, ''y'' = 1000)', x'e803');
SELECT CAST(e, 'Int16') FROM format(RowBinary, 'e Enum16(''x'' = -1000, ''y'' = 1000)', x'0000'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

SELECT 'RowBinary, nested';
SELECT n FROM format(RowBinary, 'n Nullable(Enum8(''a'' = 5, ''b'' = 6))', x'01');
SELECT CAST(n, 'Nullable(Int8)') FROM format(RowBinary, 'n Nullable(Enum8(''a'' = 5, ''b'' = 6))', x'0007'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(a, 'Array(Int8)') FROM format(RowBinary, 'a Array(Enum8(''a'' = 5, ''b'' = 6))', x'020507'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(m, 'Map(Int8, UInt8)') FROM format(RowBinary, 'm Map(Enum8(''a'' = 5, ''b'' = 6), UInt8)', x'010701'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(m, 'Map(UInt8, Int8)') FROM format(RowBinary, 'm Map(UInt8, Enum8(''a'' = 5, ''b'' = 6))', x'010107'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(t, 'Tuple(Int8, UInt8)') FROM format(RowBinary, 't Tuple(Enum8(''a'' = 5, ''b'' = 6), UInt8)', x'0701'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT v FROM format(RowBinary, 'v Variant(Enum8(''a'' = 5, ''b'' = 6), String)', x'010568656c6c6f');
SELECT CAST(variantElement(v, 'Enum8(''a'' = 5, ''b'' = 6)'), 'Nullable(Int8)') FROM format(RowBinary, 'v Variant(Enum8(''a'' = 5, ''b'' = 6), String)', x'0007'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(j.a, 'Int8') FROM format(RowBinary, 'j JSON(a Enum8(''a'' = 5, ''b'' = 6))', x'01016107'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT j FROM format(RowBinary, 'j Nullable(JSON(a Enum8(''a'' = 5, ''b'' = 6)))', x'01');
SELECT t FROM format(RowBinary, 't Nullable(Tuple(e Enum8(''a'' = 5, ''b'' = 6), u UInt8))', x'01');
SELECT CAST(t.e, 'Nullable(Int8)') FROM format(RowBinary, 't Nullable(Tuple(e Enum8(''a'' = 5, ''b'' = 6), u UInt8))', x'000701'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

SELECT 'RowBinaryWithNamesAndTypes, RowBinaryWithDefaults';
SELECT CAST(e, 'Int8') FROM format(RowBinaryWithNamesAndTypes, 'e Enum8(''a'' = 5, ''b'' = 6)', x'01016517456e756d3828276127203d20352c20276227203d20362907'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT e FROM format(RowBinaryWithDefaults, 'e Enum8(''a'' = 5, ''b'' = 6)', x'01');

SELECT 'Native';
SELECT e FROM format(Native, x'0101016517456e756d3828276127203d20352c20276227203d20362905');
SELECT CAST(e, 'Int8') FROM format(Native, x'0101016517456e756d3828276127203d20352c20276227203d20362907'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(e, 'Int8') FROM format(Native, x'0101016517456e756d3828276127203d20352c20276227203d20362907') SETTINGS check_conversion_from_numbers_to_enum = 0;
-- A NULL row whose nested value is 7, then a column without NULLs holding 7.
SELECT e FROM format(Native, x'01010165214e756c6c61626c6528456e756d3828276127203d20352c20276227203d203629290107');
SELECT CAST(e, 'Nullable(Int8)') FROM format(Native, x'01010165214e756c6c61626c6528456e756d3828276127203d20352c20276227203d203629290007'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
-- An `Enum` with a gap: a NULL row whose nested value is outside the range, or inside it but not an element, then a non-NULL non-element.
SELECT e FROM format(Native, x'01020165214e756c6c61626c6528456e756d3828276127203d20312c20276327203d2033292901000703');
SELECT e FROM format(Native, x'01020165214e756c6c61626c6528456e756d3828276127203d20312c20276327203d2033292901000203');
SELECT CAST(e, 'Nullable(Int8)') FROM format(Native, x'01010165214e756c6c61626c6528456e756d3828276127203d20312c20276327203d203329290002'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT * FROM format(Native, 'e Enum8(''a'' = 5, ''b'' = 6), f Enum8(''x'' = 9)', x'0101016517456e756d3828276127203d20352c20276227203d20362905');
-- A NULL row of a `Nullable(Tuple)` hides an inner non-NULL 7 and a `Variant` holding 7, but not the elements of an `Array`.
SELECT t FROM format(Native, x'01010174344e756c6c61626c65285475706c65286e204e756c6c61626c6528456e756d3828276127203d20352c20276227203d203629292929010007');
SELECT t FROM format(Native, x'01020174344e756c6c61626c65285475706c65286e204e756c6c61626c6528456e756d3828276127203d20352c20276227203d203629292929010000010700');
SELECT t FROM format(Native, x'010101743b4e756c6c61626c65285475706c6528762056617269616e7428456e756d3828276127203d20352c20276227203d2036292c20537472696e672929290000000000000000010007');
SELECT CAST(t.arr, 'Array(Int8)') FROM format(Native, x'01010174334e756c6c61626c65285475706c652861727220417272617928456e756d3828276127203d20352c20276227203d20362929292901010000000000000007'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

SELECT 'Buffers';
SELECT e FROM format(Buffers, 'e Enum8(''a'' = 5, ''b'' = 6)', x'01000000000000000100000000000000010000000000000005');
SELECT CAST(e, 'Int8') FROM format(Buffers, 'e Enum8(''a'' = 5, ''b'' = 6)', x'01000000000000000100000000000000010000000000000007'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(e, 'Int8') FROM format(Buffers, 'e Enum8(''a'' = 5, ''b'' = 6)', x'01000000000000000100000000000000010000000000000007') SETTINGS check_conversion_from_numbers_to_enum = 0;

SELECT 'INSERT';
DROP TABLE IF EXISTS t_enum;
CREATE TABLE t_enum (e Enum8('a' = 5, 'b' = 6)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_enum SELECT * FROM format(RowBinary, 'e Enum8(''a'' = 5, ''b'' = 6)', x'07'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT count() FROM t_enum;
DROP TABLE t_enum;

-- `RowBinary` parses with the serialization hints of the insertion table, here `Sparse`.
DROP TABLE IF EXISTS t_sparse;
CREATE TABLE t_sparse (e Enum8('z' = 0, 'a' = 5, 'b' = 6)) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0;
INSERT INTO t_sparse SELECT if(number = 0, 'a', 'z') FROM numbers(100);
SELECT serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_sparse' AND column = 'e' AND active;
INSERT INTO FUNCTION file(currentDatabase() || '_06298_bad.bin', 'RowBinary', 'e Int8') SELECT * FROM values('e Int8', 0, 7, 0) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06298_good.bin', 'RowBinary', 'e Int8') SELECT * FROM values('e Int8', 0, 5, 0) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO t_sparse SELECT * FROM file(currentDatabase() || '_06298_bad.bin', 'RowBinary', 'e Enum8(''z'' = 0, ''a'' = 5, ''b'' = 6)') SETTINGS enable_parsing_to_custom_serialization = 1; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
INSERT INTO t_sparse SELECT * FROM file(currentDatabase() || '_06298_good.bin', 'RowBinary', 'e Enum8(''z'' = 0, ''a'' = 5, ''b'' = 6)') SETTINGS enable_parsing_to_custom_serialization = 1;
SELECT count() FROM t_sparse;
DROP TABLE t_sparse;
