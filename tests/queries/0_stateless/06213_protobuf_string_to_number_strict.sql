-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf formats are not built in the fast test.

-- A String column matched to a numeric Protobuf field, and a string field read into a numeric
-- column, must parse the whole string: trailing garbage ('12abc'), no digits at all ('abc'), a
-- fraction for an integer field ('1.5'), and an out-of-range value all throw PROTOBUF_BAD_CAST
-- instead of silently converting a prefix of the string or wrapping around.
-- https://github.com/ClickHouse/ClickHouse/issues/139019

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

SET format_schema = 'syntax = "proto3"; message M { int32 i32 = 1; uint64 u64 = 2; double d = 3; }';

-- Valid values keep working, including a leading '+', a negative number, and the bounds of the type.
SELECT 'i32', hex(formatRow('Protobuf', '12'::String AS i32));
SELECT 'i32 +', hex(formatRow('Protobuf', '+12'::String AS i32));
SELECT 'i32 -', hex(formatRow('Protobuf', '-7'::String AS i32));
SELECT 'i32 min', hex(formatRow('Protobuf', '-2147483648'::String AS i32));
SELECT 'u64 max', hex(formatRow('Protobuf', '18446744073709551615'::String AS u64));
SELECT 'double', hex(formatRow('Protobuf', '1.5'::String AS d));

-- A FixedString column is padded with zero bytes up to N; the padding is not part of the value.
SELECT 'fs short', hex(formatRow('Protobuf', toFixedString('12', 4) AS i32));
SELECT 'fs exact', hex(formatRow('Protobuf', toFixedString('1234', 4) AS i32));
SELECT 'lc string', hex(formatRow('Protobuf', '12'::LowCardinality(String) AS i32));
SELECT 'lc fs', hex(formatRow('Protobuf', toFixedString('12', 4)::LowCardinality(FixedString(4)) AS i32));

-- The whole string must be consumed and the value must fit the type.
SELECT hex(formatRow('Protobuf', '12abc'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', 'abc'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '1.5'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '99999999999'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', ''::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '12abc'::String AS u64)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '18446744073709551616'::String AS u64)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '-2147483649'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', 'abc'::String AS d)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '1.5x'::String AS d)); -- { serverError PROTOBUF_BAD_CAST }
-- Trailing garbage in a FixedString is still rejected: only the zero padding is dropped.
SELECT hex(formatRow('Protobuf', toFixedString('12abc', 8) AS i32)); -- { serverError PROTOBUF_BAD_CAST }

-- The reverse direction: a string field read into a numeric column.
SET format_schema = 'syntax = "proto3"; message M { string s = 1; }';

-- s = '12' and s = '1.5' read into matching numeric columns keep working.
SELECT * FROM format(ProtobufSingle, 's Int32', unhex('0A023132'));
SELECT * FROM format(ProtobufSingle, 's Float64', unhex('0A03312E35'));

-- s = '12abc', s = 'abc', s = '1.5' into an integer column, s = '99999999999' into Int32.
SELECT * FROM format(ProtobufSingle, 's Int32', unhex('0A053132616263')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 's UInt64', unhex('0A03616263')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 's Int32', unhex('0A03312E35')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 's Int32', unhex('0A0B3939393939393939393939')); -- { serverError PROTOBUF_BAD_CAST }
-- The parsed value must fit the column type: s = '300' into UInt8.
SELECT * FROM format(ProtobufSingle, 's UInt8', unhex('0A03333030')); -- { serverError PROTOBUF_BAD_CAST }
-- s = 'true' into a Bool column: Bool is a UInt8 column, so it goes through the same numeric parse.
SELECT * FROM format(ProtobufSingle, 's Bool', unhex('0A0474727565')); -- { serverError PROTOBUF_BAD_CAST }
