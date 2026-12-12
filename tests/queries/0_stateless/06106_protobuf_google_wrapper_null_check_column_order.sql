-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A NULL wrapper is omitted whatever the order of the wrapper columns.

SET format_schema_source = 'string';
SET output_format_protobuf_nullables_with_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message StringValue { string value = 1; int32 extra = 2; } message W { StringValue s = 1; int32 k = 2; }';
SET format_schema_message_name = 'W';

-- { echo }

SELECT hex(formatRow('Protobuf', CAST(NULL, 'Nullable(String)') AS s, toInt32(0) AS `s.extra`, toInt32(1) AS k));
SELECT hex(formatRow('Protobuf', toInt32(0) AS `s.extra`, CAST(NULL, 'Nullable(String)') AS s, toInt32(1) AS k));
SELECT hex(formatRow('Protobuf', CAST(NULL, 'Nullable(String)') AS s, toInt32(1) AS k));
SELECT hex(formatRow('Protobuf', CAST('a', 'Nullable(String)') AS s, toInt32(0) AS `s.extra`, toInt32(1) AS k));
SELECT hex(formatRow('Protobuf', toInt32(0) AS `s.extra`, CAST('a', 'Nullable(String)') AS s, toInt32(1) AS k));
SELECT hex(formatRow('Protobuf', toInt32(0) AS `s.extra`, CAST('', 'Nullable(String)') AS s, toInt32(1) AS k));
