-- Tags: no-fasttest
-- Protobuf is unavailable in fasttest.
SET format_schema_source = 'string';
SET format_schema_message_name = 'Row';
SET format_schema = 'syntax = "proto3"; enum E { ZERO = 0; RED = 7; BLUE = 9; OTHER = 11; } message Row { E color = 1; }';

-- Exact names win regardless of the numeric order of the column elements.
SELECT color FROM format(ProtobufSingle, 'color Enum8(\'ZERO\' = 0, \'red\' = 1, \'RED\' = 2)', x'0807');
SELECT color FROM format(ProtobufSingle, 'color Enum8(\'ZERO\' = 0, \'RED\' = 1, \'red\' = 2)', x'0807');
SELECT color FROM format(Protobuf, 'color Enum16(\'ZERO\' = 0, \'red\' = 300, \'RED\' = 400)', x'020807');

-- Both spellings can still be written to a single protobuf destination.
SELECT hex(formatRow('Protobuf', CAST('RED' AS Enum8('ZERO' = 0, 'red' = 1, 'RED' = 2)) AS color));
SELECT hex(formatRow('Protobuf', CAST('red' AS Enum16('ZERO' = 0, 'red' = 300, 'RED' = 400)) AS color));

-- Unique case-insensitive and numeric fallbacks.
SELECT color FROM format(Protobuf, 'color Enum16(\'ZERO\' = 0, \'Blue\' = 500, \'unknown\' = 11)', x'02080902080B') ORDER BY color;
SELECT hex(formatRow('Protobuf', CAST('unknown' AS Enum8('ZERO' = 0, 'unknown' = 11)) AS color));
