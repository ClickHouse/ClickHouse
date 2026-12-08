-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- With flattened Google wrappers, an empty wrapper gives the default of the type and an absent wrapper gives NULL,
-- for a LowCardinality(Nullable(T)) column exactly as for a Nullable(T) column.

SET format_schema_source = 'string';
SET input_format_protobuf_flatten_google_wrappers = 1;
SET allow_suspicious_low_cardinality_types = 1;
SET format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message W { google.protobuf.StringValue s = 1; int32 k = 2; google.protobuf.Int32Value i = 3; repeated google.protobuf.StringValue r = 4; }';
SET format_schema_message_name = 'W';

-- { echo }

-- An empty wrapper.
SELECT s, isNull(s) FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s) FROM format(ProtobufSingle, 's Nullable(String), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s) FROM format(ProtobufSingle, 's LowCardinality(String), k Int32', '\x0a\x00\x10\x01');
SELECT i, isNull(i) FROM format(ProtobufSingle, 'i LowCardinality(Nullable(Int32)), k Int32', '\x1a\x00\x10\x01');

-- An absent wrapper and a wrapper with a value.
SELECT s, isNull(s) FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), k Int32', '\x10\x01');
SELECT i, isNull(i) FROM format(ProtobufSingle, 'i LowCardinality(Nullable(Int32)), k Int32', '\x10\x01');
SELECT s, isNull(s) FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), k Int32', '\x0a\x03\x0a\x01\x61\x10\x01');

-- A wrapper that occurs twice is merged.
SELECT s FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), k Int32', '\x0a\x03\x0a\x01\x61\x0a\x00\x10\x01');
SELECT s FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), k Int32', '\x0a\x00\x0a\x03\x0a\x01\x61\x10\x01');
SELECT s FROM format(ProtobufSingle, 's Nullable(String), k Int32', '\x0a\x03\x0a\x01\x61\x0a\x00\x10\x01');
SELECT s FROM format(ProtobufSingle, 's Nullable(String), k Int32', '\x0a\x00\x0a\x03\x0a\x01\x61\x10\x01');

-- A repeated wrapper.
SELECT r FROM format(ProtobufSingle, 'r Array(LowCardinality(Nullable(String))), k Int32', '\x22\x00\x22\x03\x0a\x01\x61\x10\x01');
SELECT r FROM format(ProtobufSingle, 'r Array(Nullable(String)), k Int32', '\x22\x00\x22\x03\x0a\x01\x61\x10\x01');

-- ClickHouse writes '' as an empty wrapper and NULL as an absent one, so both read back.
SET output_format_protobuf_nullables_with_google_wrappers = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06065.pb', Protobuf, 's LowCardinality(Nullable(String)), k Int32')
SELECT * FROM values('s LowCardinality(Nullable(String)), k Int32', ('', 1), ('a', 2), (NULL, 3))
SETTINGS engine_file_truncate_on_insert = 1;
SELECT s, isNull(s), k FROM file(currentDatabase() || '_06065.pb', Protobuf, 's LowCardinality(Nullable(String)), k Int32') ORDER BY k;

-- A wrapper message defined in the schema with fields besides `value`: only `value` reads as the default.
SET format_schema = 'syntax = "proto3"; package google.protobuf; message StringValue { string value = 1; int32 extra = 2; string note = 3; Foo foo = 4; } message Foo { string x = 1; } message W2 { StringValue s = 1; int32 k = 2; }';
SET format_schema_message_name = 'W2';
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), `s.extra` Int32, k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's Nullable(String), `s.extra` Int32, k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.note`, k FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), `s.note` LowCardinality(String), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), `s.extra` Int32, k Int32', '\x0a\x02\x10\x05\x10\x01');
SELECT s, isNull(s), `s.foo.x`, k FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), `s.foo.x` Nullable(String), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's String, `s.extra` Nullable(Int32), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's Nullable(String), `s.extra` Nullable(Int32), k Int32', '\x0a\x00\x10\x01');
SELECT s, isNull(s), `s.extra`, k FROM format(ProtobufSingle, 's LowCardinality(Nullable(String)), `s.extra` LowCardinality(Nullable(Int32)), k Int32', '\x0a\x00\x10\x01');

-- A parent message that occurs twice is merged, so a wrapper in its later occurrence is present.
SET format_schema = 'syntax = "proto3"; package google.protobuf; message StringValue { string value = 1; } message Int32Value { int32 value = 1; } message N { StringValue s = 1; Int32Value i = 2; } message W3 { N n = 1; int32 k = 2; }';
SET format_schema_message_name = 'W3';
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` LowCardinality(Nullable(String)), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01');
SELECT `n.i`, isNull(`n.i`), k FROM format(ProtobufSingle, '`n.i` LowCardinality(Nullable(Int32)), k Int32', '\x0a\x00\x0a\x02\x12\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` LowCardinality(Nullable(String)), k Int32', '\x0a\x05\x0a\x03\x0a\x01\x61\x0a\x02\x0a\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` LowCardinality(Nullable(String)), k Int32', '\x0a\x02\x0a\x00\x0a\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` LowCardinality(Nullable(String)), k Int32', '\x0a\x00\x0a\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(Protobuf, '`n.s` LowCardinality(Nullable(String)), k Int32', '\x08\x0a\x00\x0a\x02\x0a\x00\x10\x01\x04\x0a\x00\x10\x02\x08\x0a\x00\x0a\x02\x0a\x00\x10\x03') ORDER BY k;
