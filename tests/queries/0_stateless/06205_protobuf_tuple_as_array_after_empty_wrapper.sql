-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- An empty Google wrapper followed by one with a value, read into Nullable(Tuple(Int32)), after a row that has the wrapper value.

SET format_schema_source = 'string';
SET input_format_protobuf_flatten_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; } message R { Int32Value w = 1; int32 k = 2; }';
SET format_schema_message_name = 'R';

-- w { value: 1 } / w {}, w { value: 2 }
SELECT w, k FROM format(Protobuf, 'w Nullable(Tuple(Int32)), k Int32', '\x06\x0a\x02\x08\x01\x10\x01\x08\x0a\x00\x0a\x02\x08\x02\x10\x02') ORDER BY k;
