-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET input_format_protobuf_oneof_presence = 1;

-- A message with x = 7 (field 256).
SELECT * FROM format(ProtobufSingle, 'x Int32, choice UInt16', '\x80\x10\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 256; } }';
SELECT * FROM format(ProtobufSingle, 'x Int32, choice UInt8', '\x80\x10\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 256; } }'; -- { serverError DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD }

-- A message with x = 7 (field 128).
SELECT * FROM format(ProtobufSingle, 'x Int32, choice UInt8', '\x80\x08\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 128; } }';
SELECT * FROM format(ProtobufSingle, 'x Int32, choice Int16', '\x80\x08\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 128; } }';
SELECT * FROM format(ProtobufSingle, 'x Int32, choice Int8', '\x80\x08\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 128; } }'; -- { serverError DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD }

-- A message with x = 7 (field 127).
SELECT * FROM format(ProtobufSingle, 'x Int32, choice Int8', '\xF8\x07\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 127; } }';

-- A message branch without columns whose tag does not fit is stored as omitted, like a tag missing from the Enum.
-- Messages with x = 5 (field 1) and an empty e (field 200).
SELECT * FROM format(ProtobufSingle, 'x Int32, choice Int8', '\x08\x05') SETTINGS format_schema = 'syntax = "proto3"; message E { int32 a = 1; } message M { oneof choice { int32 x = 1; E e = 200; } }';
SELECT * FROM format(ProtobufSingle, 'x Int32, choice Int8', '\xC2\x0C\x00') SETTINGS format_schema = 'syntax = "proto3"; message E { int32 a = 1; } message M { oneof choice { int32 x = 1; E e = 200; } }';
