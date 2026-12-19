-- Tags: no-fasttest
-- no-fasttest: the Protobuf formats are not built in the Fast test.

-- A protobuf enum number is mapped by name to an Enum element even when the number does not fit into the Enum type.
SET format_schema_source = 'string', format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { enum E { A = 0; B = 256; C = -256; D = 200; } E x = 1; }';

SELECT x, hex(formatRow('Protobuf', x)) FROM (SELECT CAST(arrayJoin(['A', 'B', 'C', 'D']), 'Enum8(\'A\' = 0, \'B\' = 1, \'C\' = 2, \'D\' = 3)') AS x);
SELECT x FROM format(Protobuf, 'x Enum8(\'A\' = 0, \'B\' = 1, \'C\' = 2, \'D\' = 3)', x'00030880020B0880FEFFFFFFFFFFFFFF01');
SELECT x FROM format(Protobuf, 'x Enum8(\'A\' = 0, \'B\' = 1, \'C\' = 2, \'D\' = 3)', x'0308C801');

-- Numbers that are not in the protobuf enum are rejected.
SELECT x FROM format(Protobuf, 'x Enum8(\'A\' = 0, \'B\' = 1, \'C\' = 2, \'D\' = 3)', x'020802'); -- { serverError PROTOBUF_BAD_CAST }
SELECT x FROM format(Protobuf, 'x Enum8(\'A\' = 0, \'B\' = 1, \'C\' = 2, \'D\' = 3)', x'03088004'); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { enum E { A = 0; B = 65536; } E x = 1; }';
SELECT x, hex(formatRow('Protobuf', x)) FROM (SELECT CAST('B', 'Enum16(\'A\' = 0, \'B\' = 1)') AS x);
SELECT x FROM format(Protobuf, 'x Enum16(\'A\' = 0, \'B\' = 1)', x'0408808004');
