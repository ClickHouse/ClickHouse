-- Tags: no-fasttest
-- no-fasttest: needs the Protobuf, Cap'n Proto and MsgPack libraries.

-- https://github.com/ClickHouse/ClickHouse/issues/148731
-- The last byte of a row in a binary format is data, even when it is equal to the newline character.

SELECT 'RowBinary', hex(formatRowNoNewline('RowBinary', toUInt8(number))) FROM numbers(9, 3) ORDER BY number;
SELECT 'RowBinaryWithNames', hex(formatRowNoNewline('RowBinaryWithNames', toUInt8(10) AS a));
SELECT 'RowBinaryWithNamesAndTypes', hex(formatRowNoNewline('RowBinaryWithNamesAndTypes', toUInt8(10) AS a));
SELECT 'MsgPack', hex(formatRowNoNewline('MsgPack', toUInt8(10)));
SELECT 'RawBLOB', hex(formatRowNoNewline('RawBLOB', 'a\n'));
SELECT 'Protobuf', hex(formatRowNoNewline('Protobuf', 10 AS id))
SETTINGS format_schema_source = 'string', format_schema = 'syntax = "proto3"; message M { int32 id = 1; }', format_schema_message_name = 'M';
SELECT 'ProtobufList', hex(formatRowNoNewline('ProtobufList', 10 AS id))
SETTINGS format_schema_source = 'string', format_schema = 'syntax = "proto3"; message M { int32 id = 1; }', format_schema_message_name = 'M';
SELECT 'CapnProto', hex(formatRowNoNewline('CapnProto', 720575940379279360::Int64 AS id))
SETTINGS format_schema_source = 'string', format_schema = '@0x801f030c2b67bf19; struct M { id @0 :Int64; }', format_schema_message_name = 'M';

-- In a text format only the newline that ends the row is removed.
SELECT 'TSV', hex(formatRowNoNewline('TSV', toUInt8(10)));
SELECT 'TSVRaw', hex(formatRowNoNewline('TSVRaw', 'a\n'));
