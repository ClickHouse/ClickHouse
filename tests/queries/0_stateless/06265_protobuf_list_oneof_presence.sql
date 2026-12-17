-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET input_format_protobuf_oneof_presence = 1;

-- An envelope with one row x = 1, and an envelope with the rows x = 1, y = 'a' and an empty row.
SELECT x, y, choice, toInt16(choice) FROM format(ProtobufList, '\x04\x0a\x02\x08\x01') SETTINGS format_schema = 'syntax = "proto3"; message Envelope { message M { oneof choice { int32 x = 1; string y = 2; } } repeated M row = 1; }';
SELECT x, y, choice, toInt16(choice) FROM format(ProtobufList, '\x0b\x0a\x02\x08\x01\x0a\x03\x12\x01\x61\x0a\x00') SETTINGS format_schema = 'syntax = "proto3"; message Envelope { message M { oneof choice { int32 x = 1; string y = 2; } } repeated M row = 1; }';
