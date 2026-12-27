-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A column which exactly matches a top-level field is read from that field,
-- even if an earlier column of a nested message has the same prefix.
SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { message Child { int32 x = 1; int32 b = 2; } Child a = 1; int32 a_b = 2; }';

-- The payload has a.x = 5, a.b = 3 and a_b = 7.
SELECT * FROM format(ProtobufSingle, 'a_x Int32, a_b Int32', x'0A04080510031007');
SELECT * FROM format(ProtobufSingle, 'a_b Int32, a_x Int32', x'0A04080510031007');

-- Without a top-level a_b field, a_b is still read from a.b.
SELECT * FROM format(ProtobufSingle, 'a_x Int32, a_b Int32', x'0A0408051003') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 x = 1; int32 b = 2; } Child a = 1; }';
