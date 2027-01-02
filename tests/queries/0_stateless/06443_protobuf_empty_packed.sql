-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message M { repeated int32 a = 1; int32 k = 2; }', format_schema_message_name = 'M';

-- Omitted, empty before another field, and empty at the end of the message.
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('1001'));
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('0A001001'));
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('10010A00'));

-- Empty occurrences between packed and unpacked values must preserve earlier elements.
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('0A0201020A000A0008031004'));

-- Wire types 6 and 7 remain invalid.
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('0A000E')); -- { serverError UNKNOWN_PROTOBUF_FORMAT }
SELECT * FROM format(ProtobufSingle, 'a Array(Int32), k Int32', unhex('0A000F')); -- { serverError UNKNOWN_PROTOBUF_FORMAT }

SET format_schema = 'syntax = "proto3"; message M { repeated fixed32 a = 1 [packed = false]; int32 k = 2; }', format_schema_message_name = 'M';
SELECT * FROM format(ProtobufSingle, 'a Array(UInt32), k Int32', unhex('0A000A04050000001006'));

-- Empty strings, bytes and embedded messages each contribute one element.
SET format_schema = 'syntax = "proto3"; message P { int32 x = 1; } message M { repeated string s = 1; repeated bytes b = 2; repeated P p = 3; }', format_schema_message_name = 'M';
SELECT s, b, length(p), p[1].x FROM format(ProtobufSingle, 's Array(String), b Array(String), p Array(Tuple(x Int32))', unhex('0A0012001A00'));
