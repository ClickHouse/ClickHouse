-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- Infinity fits a Protobuf `float` field and a `Float32` column, so it is not rejected when narrowed from `Float64`.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT hex(formatRow('Protobuf', 1.5::Float64 AS x));
SELECT hex(formatRow('Protobuf', inf::Float64 AS x));
SELECT hex(formatRow('Protobuf', -inf::Float64 AS x));
SELECT hex(formatRow('Protobuf', 1e300::Float64 AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { double x = 1; }';
SELECT x FROM format(ProtobufSingle, 'x Float32', '\x09\x00\x00\x00\x00\x00\x00\xf0\x7f');
SELECT x FROM format(ProtobufSingle, 'x Float32', '\x09\x00\x00\x00\x00\x00\x00\xf0\xff');
