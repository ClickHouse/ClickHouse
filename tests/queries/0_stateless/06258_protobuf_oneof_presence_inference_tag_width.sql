-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET describe_compact_output = 1;
SET input_format_protobuf_oneof_presence = 1;

DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 127; } }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 128; } }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 256; } }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 32767; } }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 32768; } }'; -- { serverError BAD_ARGUMENTS }
DESCRIBE TABLE format(Protobuf, '') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 32768; } }';

-- The widest tag picks the type, not the first one.
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 small = 1; int32 large = 256; } }';

-- A message with x = 1 (field 128, varint), read with the inferred structure.
SELECT * FROM format(ProtobufSingle, '\x80\x08\x01') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 x = 128; } }';
-- Messages with small = 5 (field 1) and large = 7 (field 256).
SELECT * FROM format(ProtobufSingle, '\x08\x05') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 small = 1; int32 large = 256; } }';
SELECT * FROM format(ProtobufSingle, '\x80\x10\x07') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 small = 1; int32 large = 256; } }';
