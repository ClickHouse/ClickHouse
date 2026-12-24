-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET input_format_protobuf_oneof_presence = 1;
SET format_schema = 'syntax = "proto3"; message M { message X { int32 x = 1; } oneof k { X a = 2; int32 c = 3; } }';

-- `a_old` matches the oneof member `a` by prefix, but no field of `X`. Messages: a = {x: 5}, then c = 7.
SELECT * FROM format(ProtobufSingle, $$a_old Int32, a_x Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'12020805');
SELECT * FROM format(ProtobufSingle, $$a_old Int32, a_x Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'1807');
SELECT * FROM format(ProtobufSingle, $$a_old Int32, a_x Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3), c Int32$$, x'1807');

-- A trailing unmatched column must not register a second presence serializer for `a`.
SELECT * FROM format(ProtobufSingle, $$a_x Int32, a_old Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'12020805');
SELECT * FROM format(ProtobufSingle, $$a_x Int32, a_old Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'1807');

-- Two columns that actually read the same field still conflict.
SELECT * FROM format(ProtobufSingle, $$a Tuple(x Int32), a_x Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'12020805'); -- { serverError MULTIPLE_COLUMNS_SERIALIZED_TO_SAME_PROTOBUF_FIELD }

-- No column reads a field of `X`.
SELECT * FROM format(ProtobufSingle, $$a_old Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'12020805');
SELECT * FROM format(ProtobufSingle, $$a_old Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3)$$, x'1807');

-- The same one level deeper, o = {c: 7}.
SELECT * FROM format(ProtobufSingle, $$o Tuple(a_old Int32, a_x Int32, k Enum8('omitted' = 0, 'a' = 2, 'c' = 3))$$, x'0A021807')
SETTINGS format_schema = 'syntax = "proto3"; message M { message Outer { message X { int32 x = 1; } oneof k { X a = 2; int32 c = 3; } } Outer o = 1; }';

-- The presence column `a_x` matches the member `a` by prefix. Messages: c = 5, then a = {}.
SELECT * FROM format(ProtobufSingle, $$a_x Enum8('omitted' = 0, 'a' = 2, 'c' = 3), c Int32$$, x'1805')
SETTINGS format_schema = 'syntax = "proto3"; message M { message Empty {} oneof a_x { Empty a = 2; int32 c = 3; } }';
SELECT * FROM format(ProtobufSingle, $$a_x Enum8('omitted' = 0, 'a' = 2, 'c' = 3), c Int32$$, x'1200')
SETTINGS format_schema = 'syntax = "proto3"; message M { message Empty {} oneof a_x { Empty a = 2; int32 c = 3; } }';
