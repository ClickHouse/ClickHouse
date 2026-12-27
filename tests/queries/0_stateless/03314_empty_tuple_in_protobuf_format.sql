-- Tags: no-fasttest
-- ^ depends on the Protobuf library.

DROP TABLE IF EXISTS t0;

CREATE TABLE t0 (c0 Tuple()) ENGINE = Memory();
INSERT INTO TABLE t0 (c0) VALUES (()), (());
INSERT INTO TABLE FUNCTION file(currentDatabase() || '.protobuf', 'Protobuf', 'c0 Tuple()') SELECT c0 FROM t0; -- { serverError NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS }

DROP TABLE t0;

-- Reading into an empty tuple gives one row per message.
SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message M { int32 a = 1; int32 k = 2; }';
SET format_schema_message_name = 'M';
SELECT a, k FROM format(ProtobufSingle, 'a Tuple(), k Int32', '\x10\x01');
SELECT a, k FROM format(Protobuf, 'a Tuple(), k Int32', '\x02\x10\x01\x02\x10\x02') ORDER BY k;
SELECT k, a FROM format(Protobuf, 'k Int32, a Tuple()', '\x02\x10\x01\x02\x10\x02') ORDER BY k;
SELECT * FROM format(ProtobufSingle, 'a Tuple(), k Int32', '\x08\x05\x10\x01'); -- { serverError PROTOBUF_BAD_CAST }
INSERT INTO FUNCTION file(currentDatabase() || '_03314.pb', ProtobufList, 'a Tuple(), k Int32')
SELECT (), number FROM numbers(1, 3) SETTINGS engine_file_truncate_on_insert = 1;
SELECT a, k FROM file(currentDatabase() || '_03314.pb', ProtobufList, 'a Tuple(), k Int32') ORDER BY k;

-- A map entry without a value read into an empty tuple.
SET format_schema = 'syntax = "proto3"; message MM { map<string, int32> m = 1; int32 k = 2; }';
SET format_schema_message_name = 'MM';
SELECT mapValues(m), k FROM format(ProtobufSingle, 'm Map(String, Tuple()), k Int32', '\x0a\x03\x0a\x01\x78\x10\x01');

-- An empty or absent Google wrapper read into an empty tuple.
SET input_format_protobuf_flatten_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message StringValue { string value = 1; } message W { StringValue s = 1; int32 k = 2; }';
SET format_schema_message_name = 'W';
SELECT s, k FROM format(Protobuf, 's Tuple(), k Int32', '\x04\x0a\x00\x10\x01\x02\x10\x02') ORDER BY k;
