-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf formats are not built in the fast test.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto2"; message M { optional int32 i32 = 1; optional uint64 u64 = 2; optional float f = 3; }';

SELECT hex(formatRow('Protobuf', toFixedString('', 4) AS i32));
SELECT hex(formatRow('Protobuf', toFixedString('', 4) AS u64));

SELECT hex(formatRow('Protobuf', ''::String AS i32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toFixedString('', 4) AS f)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toFixedString('1x', 4) AS i32)); -- { serverError PROTOBUF_BAD_CAST }
