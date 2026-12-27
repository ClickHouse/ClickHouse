-- Tags: no-fasttest
-- no-fasttest: the Protobuf format is not in the fasttest build.

-- A Google wrapper without `value` read into Nullable(String) is the text of 0 or false, as in a String column.

SET format_schema_source = 'string';
SET input_format_protobuf_flatten_google_wrappers = 1;
SET output_format_protobuf_nullables_with_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message W { google.protobuf.Int32Value w = 1; int32 k = 2; google.protobuf.BoolValue b = 3; google.protobuf.DoubleValue d = 4; google.protobuf.StringValue s = 5; }';
SET format_schema_message_name = 'W';

SELECT 'empty Int32Value';
SELECT w, isNull(w), k FROM format(ProtobufSingle, 'w Nullable(String), k Int32', '\x0a\x00\x10\x01');
SELECT w, k FROM format(ProtobufSingle, 'w String, k Int32', '\x0a\x00\x10\x01');
SELECT w, isNull(w), k FROM format(ProtobufSingle, 'w Nullable(String), k Int32', '\x0a\x02\x08\x00\x10\x01');
SELECT 'empty BoolValue';
SELECT b, isNull(b), k FROM format(ProtobufSingle, 'b Nullable(String), k Int32', '\x1a\x00\x10\x01');
SELECT b, k FROM format(ProtobufSingle, 'b String, k Int32', '\x1a\x00\x10\x01');
SELECT 'empty DoubleValue';
SELECT d, isNull(d), k FROM format(ProtobufSingle, 'd Nullable(String), k Int32', '\x22\x00\x10\x01');
SELECT d, k FROM format(ProtobufSingle, 'd String, k Int32', '\x22\x00\x10\x01');
SELECT 'empty StringValue';
SELECT s, isNull(s), k FROM format(ProtobufSingle, 's Nullable(String), k Int32', '\x2a\x00\x10\x01');
SELECT s, isNull(s), k FROM format(ProtobufSingle, 's Nullable(Int32), k Int32', '\x2a\x00\x10\x01');
SELECT 'absent wrappers';
SELECT w, b, k FROM format(ProtobufSingle, 'w Nullable(String), b Nullable(String), k Int32', '\x10\x01');

SELECT 'round trip';
INSERT INTO FUNCTION file(currentDatabase() || '_06065.pb', Protobuf, 'w Nullable(String), k Int32, b Nullable(String)')
SELECT * FROM values('w Nullable(String), k Int32, b Nullable(String)', ('0', 1, 'false'), ('7', 2, 'true'), (NULL, 3, NULL))
SETTINGS engine_file_truncate_on_insert = 1;
SELECT w, k, b FROM file(currentDatabase() || '_06065.pb', Protobuf, 'w Nullable(String), k Int32, b Nullable(String)') ORDER BY k;
