-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

-- The smallest value of the column type is accepted from a float, like the other values in range.
SET format_schema = 'syntax = "proto3"; message M { sfixed32 x = 1; }';
SELECT hex(formatRow('Protobuf', toInt32(-2147483648) AS x));
SELECT hex(formatRow('Protobuf', toFloat32(-2147483648) AS x));
SELECT hex(formatRow('Protobuf', toFloat64(-2147483648) AS x));
SELECT hex(formatRow('Protobuf', toFloat32(2147483648) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toFloat64(-2147483649) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message M { sfixed64 x = 1; }';
SELECT hex(formatRow('Protobuf', toFloat32(-9223372036854775808) AS x));
SELECT hex(formatRow('Protobuf', toFloat64(9223372036854775808) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message M { int64 x = 1; }';
SELECT hex(formatRow('Protobuf', toFloat64(-9223372036854775808) AS x));
SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int32', '\x0d\x00\x00\x00\xcf');
SELECT * FROM format(ProtobufSingle, 'x Int64', '\x0d\x00\x00\x00\xdf');
SET format_schema = 'syntax = "proto3"; message M { double x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int64', '\x09\x00\x00\x00\x00\x00\x00\xe0\xc3');
-- A float is still truncated toward zero.
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x09\x00\x00\x00\x00\x00\xe0\x5f\x40');
SELECT * FROM format(ProtobufSingle, 'x UInt32', '\x09\x00\x00\x00\x00\x00\x00\xe0\xbf');

-- Narrowing an infinite `Float64` to `float` keeps the infinity.
SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT hex(formatRow('Protobuf', toFloat64(inf) AS x));
SELECT hex(formatRow('Protobuf', toFloat64(-inf) AS x));
SELECT hex(formatRow('Protobuf', toFloat64(1e39) AS x)); -- { serverError PROTOBUF_BAD_CAST }

-- An out-of-range value is rejected for `Int8` and `Enum8` too, instead of wrapping around.
SET format_schema = 'syntax = "proto3"; message M { int64 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\x7f');
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\x80\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Enum8(\'a\' = 1, \'b\' = 2)', '\x08\x81\x02'); -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message M { uint32 x = 1; }';
SELECT hex(formatRow('Protobuf', toInt8(-1) AS x)); -- { serverError PROTOBUF_BAD_CAST }

-- A 32-bit field keeps the low 32 bits of the varint, and `sint32` is ZigZag-decoded after that.
SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01');
SELECT * FROM format(ProtobufSingle, 'x Enum8(\'a\' = -1, \'b\' = 1)', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x Enum8(\'a\' = -1, \'b\' = 1)', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01');
SELECT * FROM format(ProtobufSingle, 'x String', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x Decimal32(2)', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\x80\x01'); -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message M { uint32 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\x81\x80\x80\x80\x10');
SELECT * FROM format(ProtobufSingle, 'x String', '\x08\x81\x80\x80\x80\x10');
SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\x81\x80\x80\x80\x10');
SELECT * FROM format(ProtobufSingle, 'x String', '\x08\x81\x80\x80\x80\x10');
SET format_schema = 'syntax = "proto3"; enum E { Z = 0; N = -1; } message M { E x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int8', '\x08\xff\xff\xff\xff\x0f');
