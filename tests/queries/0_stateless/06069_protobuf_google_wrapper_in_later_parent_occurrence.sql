-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- Protobuf merges the occurrences of a singular message, so a wrapper in a later occurrence of its parent is present:
-- an empty one reads as the default, as in a single occurrence, not as NULL.

SET format_schema_source = 'string';
SET input_format_protobuf_flatten_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; } message StringValue { string value = 1; } message N { Int32Value w = 1; StringValue s = 2; } message W { N n = 1; int32 k = 2; }';
SET format_schema_message_name = 'W';

-- { echo }

-- One occurrence: n { s {} } and n { w {} }.
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(String), k Int32', '\x0a\x02\x12\x00\x10\x01');
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(Int32), k Int32', '\x0a\x02\x0a\x00\x10\x01');

-- The wrapper only in the later occurrence: n {}, n { s {} } and n {}, n { w {} }.
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(String), k Int32', '\x0a\x00\x0a\x02\x12\x00\x10\x01');
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(Int32), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01');
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(String), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01');

-- A later wrapper with a value: n {}, n { w { value: 0 } }.
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(String), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x08\x00\x10\x01');

-- An earlier wrapper is kept: n { s { value: "a" } }, n { s {} } and n { s {} }, n {}.
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(String), k Int32', '\x0a\x05\x12\x03\x0a\x01\x61\x0a\x02\x12\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(String), k Int32', '\x0a\x02\x12\x00\x0a\x00\x10\x01');

-- No occurrence has the wrapper: n {}, n {}.
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(String), k Int32', '\x0a\x00\x0a\x00\x10\x01');

-- An Enum gets its '' element for an empty string wrapper in either case.
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(Enum8(\'x\' = 0, \'\' = 1)), k Int32', '\x0a\x02\x12\x00\x10\x01');
SELECT `n.s`, isNull(`n.s`), k FROM format(ProtobufSingle, '`n.s` Nullable(Enum8(\'x\' = 0, \'\' = 1)), k Int32', '\x0a\x00\x0a\x02\x12\x00\x10\x01');

-- Several rows: n {}, n { s {} } / n {} / n {}, n { s {} }.
SELECT `n.s`, isNull(`n.s`), k FROM format(Protobuf, '`n.s` Nullable(String), k Int32', '\x08\x0a\x00\x0a\x02\x12\x00\x10\x01\x04\x0a\x00\x10\x02\x08\x0a\x00\x0a\x02\x12\x00\x10\x03') ORDER BY k;

-- A parent mapped to a Tuple column: n {}, n { s {} } and n { s {} }.
SELECT n, isNull(n.s), k FROM format(ProtobufSingle, 'n Tuple(w Nullable(Int32), s Nullable(String)), k Int32', '\x0a\x00\x0a\x02\x12\x00\x10\x01');
SELECT n, isNull(n.s), k FROM format(ProtobufSingle, 'n Tuple(w Nullable(Int32), s Nullable(String)), k Int32', '\x0a\x02\x12\x00\x10\x01');

-- A wrapper mapped to Nullable(Tuple(...)): n {}, n { w {} } and n { w {} }.
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(Tuple(Enum8(\'a\' = 1, \'b\' = 2))), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01');
SELECT `n.w`, isNull(`n.w`), k FROM format(ProtobufSingle, '`n.w` Nullable(Tuple(Enum8(\'a\' = 1, \'b\' = 2))), k Int32', '\x0a\x02\x0a\x00\x10\x01');
