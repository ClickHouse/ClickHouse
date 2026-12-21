-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

SET format_schema_source = 'string';
SET format_schema_message_name = 'Message';
SET describe_compact_output = 1;

-- The Enum16 bounds (the first query is the report).
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { minimum = -32768; } optional E value = 1; }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { minimum = -32768; maximum = 32767; } optional E value = 1; }';
-- The Enum8 bounds, and one past each of them.
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { minimum = -128; maximum = 127; } optional E value = 1; }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { below = -129; } optional E value = 1; }';
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { above = 128; } optional E value = 1; }';
-- Numbers that fit neither width.
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { below = -32769; } optional E value = 1; }'; -- { serverError BAD_ARGUMENTS }
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { above = 32768; } optional E value = 1; }'; -- { serverError BAD_ARGUMENTS }
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { lowest = -2147483648; } optional E value = 1; }'; -- { serverError BAD_ARGUMENTS }
-- With skipping, only the field that fits no width is left out.
DESCRIBE TABLE format(Protobuf, '') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto2"; message Message { enum E { minimum = -32768; } optional E value = 1; enum F { below = -32769; } optional F skipped = 2; optional int32 x = 3; }';
-- A message with value = -32768 (field 1, varint), read with the inferred structure.
SELECT value FROM format(ProtobufSingle, '\x08\x80\x80\xfe\xff\xff\xff\xff\xff\xff\x01') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { zero = 0; minimum = -32768; } optional E value = 1; }';
-- The same schema without the field (only field 2 is set) gives the default, so the line above reads the payload.
SELECT value FROM format(ProtobufSingle, '\x10\x00') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { zero = 0; minimum = -32768; } optional E value = 1; }';
-- Aliases (allow_alias) keep the first declared name of each number.
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto2"; message Message { enum E { option allow_alias = true; zero = 0; also_zero = 0; minimum = -32768; } optional E value = 1; }';
SELECT x FROM format(ProtobufSingle, '\x10\x2a') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message Message { enum E { option allow_alias = true; ZERO = 0; MINIMUM = -32768; LEGACY_MINIMUM = -32768; } E value = 1; int32 x = 2; }';
SELECT value, x FROM format(ProtobufSingle, '\x08\x80\x80\xfe\xff\xff\xff\xff\xff\xff\x01\x10\x2a') SETTINGS format_schema = 'syntax = "proto3"; message Message { enum E { option allow_alias = true; ZERO = 0; MINIMUM = -32768; LEGACY_MINIMUM = -32768; } E value = 1; int32 x = 2; }';
