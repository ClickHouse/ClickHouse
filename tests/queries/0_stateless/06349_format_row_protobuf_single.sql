-- Tags: no-fasttest
-- Tag no-fasttest: depends on the Protobuf library.

-- https://github.com/ClickHouse/ClickHouse/issues/143693
-- formatRow and formatRowNoNewline serialize each row of ProtobufSingle as its own message.

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message M { int32 id = 1; }';
SET format_schema_message_name = 'M';

SELECT hex(formatRowNoNewline('ProtobufSingle', 5 AS id));
SELECT hex(formatRow('ProtobufSingle', 5 AS id));
SELECT hex(formatRow('ProtobufSingle', number AS id)) FROM numbers(1, 3);
