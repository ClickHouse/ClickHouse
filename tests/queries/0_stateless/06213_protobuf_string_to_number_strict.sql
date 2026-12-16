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
SELECT 'u64 max', hex(formatRow('Protobuf', '18446744073709551615'::String AS u64));
SELECT 'double', hex(formatRow('Protobuf', '1.5'::String AS d));

-- The whole string must be consumed and the value must fit the type.
SELECT hex(formatRow('Protobuf', '12abc'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', 'abc'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '1.5'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '99999999999'::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', ''::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '12abc'::String AS u64)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '18446744073709551616'::String AS u64)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', 'abc'::String AS d)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '1.5x'::String AS d)); -- { serverError PROTOBUF_BAD_CAST }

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
