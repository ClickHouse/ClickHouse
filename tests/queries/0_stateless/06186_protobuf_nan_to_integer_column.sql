-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

-- Reading a NaN `double` / `float` field into a column of an integer or date type fails like infinity does.
SET format_schema = 'syntax = "proto3"; message M { double x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Float64', '\x09\x00\x00\x00\x00\x00\x00\xf8\x7f');
SELECT * FROM format(ProtobufSingle, 'x Int32', '\x09\x00\x00\x00\x00\x00\x00\x04\x40');
SELECT * FROM format(ProtobufSingle, 'x Int32', '\x09\x00\x00\x00\x00\x00\x00\xf0\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int32', '\x09\x00\x00\x00\x00\x00\x00\xf8\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt64', '\x09\x00\x00\x00\x00\x00\x00\xf8\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Date', '\x09\x00\x00\x00\x00\x00\x00\xf8\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x DateTime', '\x09\x00\x00\x00\x00\x00\x00\xf8\x7f'); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x UInt8', '\x0d\x00\x00\xc0\x7f'); -- { serverError PROTOBUF_BAD_CAST }

-- The same for a NaN default of an absent proto2 field.
SET format_schema = 'syntax = "proto2"; message M { optional int32 i = 1; optional double x = 2 [default = nan]; }';
SELECT * FROM format(ProtobufSingle, 'i Int32, x Int32', '\x08\x01'); -- { serverError PROTOBUF_BAD_CAST }

-- Writing a NaN into an integer field fails too; a float field still takes it.
SET format_schema = 'syntax = "proto3"; message M { int32 i = 1; fixed32 f = 2; double d = 3; }';
SELECT hex(formatRow('Protobuf', 2.5::Float64 AS i));
SELECT length(formatRow('Protobuf', nan::Float64 AS d));
SELECT hex(formatRow('Protobuf', inf::Float64 AS i)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', nan::Float64 AS i)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', nan::Float32 AS f)); -- { serverError PROTOBUF_BAD_CAST }
