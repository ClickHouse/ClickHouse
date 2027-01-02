-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A Protobuf enum value is read into the Enum element with the same name in the same case.
SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; enum E { Z = 0; A = 5; } message M { E e = 1; }';

-- The payload has e = A.
SELECT e FROM format(ProtobufSingle, 'e Enum8(\'Z\' = 0, \'a\' = 1, \'A\' = 2)', x'0805');
SELECT e FROM format(ProtobufSingle, 'e Enum8(\'Z\' = 0, \'A\' = 1, \'a\' = 2)', x'0805');
SELECT e FROM format(ProtobufSingle, 'e Enum16(\'Z\' = 0, \'a\' = 1, \'A\' = 2)', x'0805');

-- Without an element of the same case, the value is still read case-insensitively.
SELECT e FROM format(ProtobufSingle, 'e Enum8(\'Z\' = 0, \'a\' = 1)', x'0805');

-- The element A is written as A, so it must be read back as A.
SELECT hex(formatRow('Protobuf', CAST('A', 'Enum8(\'Z\' = 0, \'a\' = 1, \'A\' = 2)') AS e));
SELECT hex(formatRow('Protobuf', CAST('a', 'Enum8(\'Z\' = 0, \'a\' = 1, \'A\' = 2)') AS e));
SELECT e FROM format(Protobuf, 'e Enum8(\'Z\' = 0, \'a\' = 1, \'A\' = 2)', x'020805');
