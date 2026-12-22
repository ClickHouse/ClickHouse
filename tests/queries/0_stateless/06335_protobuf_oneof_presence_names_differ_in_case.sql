-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- https://github.com/ClickHouse/ClickHouse/issues/143430
-- The presence column of a oneof is the one with its name in the same case, when names differ only in case.
SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

SELECT a, b, toInt8(Choice), toInt8(choice)
FROM format(ProtobufSingle, x'08051007')
SETTINGS input_format_protobuf_oneof_presence = 1,
    format_schema = 'syntax="proto3"; message M { oneof Choice { int32 a=1; } oneof choice { int32 b=2; } }';

SELECT a, b, toInt8(Choice), toInt8(choice)
FROM format(ProtobufSingle, x'08051007')
SETTINGS input_format_protobuf_oneof_presence = 1,
    format_schema = 'syntax="proto3"; message M { oneof choice { int32 a=1; } oneof Choice { int32 b=2; } }';
