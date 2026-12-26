-- Tags: no-fasttest
-- https://github.com/ClickHouse/ClickHouse/issues/143701
-- A column starting with '_' or '.' must not be matched to a field of an unrelated nested message.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax="proto3"; message T { int32 value=1; } message M { T foo=1; int32 id=2; }';

SELECT * FROM format(ProtobufSingle, '_value Int32, id Int32', x'0a0208051009');
SELECT * FROM format(ProtobufSingle, '`.value` Int32, id Int32', x'0a0208051009');
SELECT * FROM format(ProtobufSingle, 'foo_value Int32, id Int32', x'0a0208051009');
SELECT * FROM format(ProtobufSingle, '`foo.value` Int32, id Int32', x'0a0208051009');
