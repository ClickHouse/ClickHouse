-- Tags: no-fasttest
-- Fasttest omits the library required by `Protobuf`.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET describe_compact_output = 1;
SET input_format_protobuf_oneof_presence = 1;

DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { oneof choice { int32 omitted = 1; } }';

-- A field outside the group leaves the original marker available.
DESCRIBE TABLE format(Protobuf, '') SETTINGS format_schema = 'syntax = "proto3"; message M { int32 omitted = 1; oneof choice { int32 x = 2; } }';

SET format_schema = 'syntax = "proto3"; message M { oneof choice { int32 omitted_2 = 1; int32 omitted_1 = 2; int32 omitted = 128; } }';
DESCRIBE TABLE format(Protobuf, '');

-- An empty message, an explicitly selected zero at tag 128, and a value at tag 2.
SELECT choice, toInt16(choice), omitted, omitted_1
FROM format(Protobuf, '\x00\x03\x80\x08\x00\x02\x10\x07');
