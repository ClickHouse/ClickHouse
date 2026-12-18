-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- Fields whose names differ only in case are read from the field with the same case.
SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { int32 Nested = 1; int32 nested = 2; }';

-- The payload has Nested = 5 and nested = 7.
SELECT * FROM format(ProtobufSingle, x'08051007');
SELECT * FROM format(ProtobufSingle, 'nested Int32, Nested Int32', x'08051007');

-- Without a field of the same case, the column is still read case-insensitively.
SELECT * FROM format(ProtobufSingle, 'NESTED Int32', x'0805') SETTINGS format_schema = 'syntax = "proto3"; message M { int32 Nested = 1; }';

-- The same for nested messages, whose columns are named with the field as a prefix.
SET format_schema = 'syntax = "proto3"; message T { int32 value = 1; } message M { T Nested = 1; T nested = 2; }';

-- The payload has Nested.value = 5 and nested.value = 7.
SELECT * FROM format(ProtobufSingle, x'0a02080512020807');
SELECT * FROM format(ProtobufSingle, 'nested_value Int32', x'0a02080512020807');
SELECT * FROM format(ProtobufSingle, 'Nested_value Int32', x'0a02080512020807');

-- A shorter field name in the same case is another field, not the same one in another case.
SET format_schema = 'syntax = "proto3"; message T { int32 value = 1; } message U { int32 other = 1; } message M { T Outer_inner = 1; U outer = 2; int32 id = 3; }';
SELECT * FROM format(ProtobufSingle, 'outer_inner_value Int32, id Int32', x'0a0208051809');

-- A dot in the column name stands for an underscore in the field name.
SET format_schema = 'syntax = "proto3"; message M { int32 Foo_bar = 1; int32 foo_bar = 2; }';
SELECT * FROM format(ProtobufSingle, '`foo.bar` Int32', x'08051007');
SET format_schema = 'syntax = "proto3"; message T { int32 value = 1; } message M { T Foo_bar = 1; T foo_bar = 2; }';
SELECT * FROM format(ProtobufSingle, '`foo.bar_value` Int32', x'0a02080512020807');
