-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A message mapped to a Nullable(Tuple(...)) column that is absent in an earlier occurrence of its parent reads like a single occurrence.

SET format_schema_source = 'string';
SET input_format_protobuf_flatten_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; } message StringValue { string value = 1; } message BoolValue { bool value = 1; } message M { Int32Value w = 1; StringValue s = 2; int32 x = 3; BoolValue b = 4; } message P { M m = 1; int32 z = 2; repeated int32 r = 3; } message R { P p = 1; int32 k = 2; }';
SET format_schema_message_name = 'R';

-- { echo }

-- p { m { w {} } } and p {}, p { m { w {} } }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x04\x0a\x02\x0a\x00\x10\x01') ORDER BY k;
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x01') ORDER BY k;
-- p { m { s {} } } and p {}, p { m { s {} } }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(s Nullable(Enum8(\'x\' = 0, \'\' = 1)))), k Int32', '\x0a\x04\x0a\x02\x12\x00\x10\x01') ORDER BY k;
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(s Nullable(Enum8(\'x\' = 0, \'\' = 1)))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x12\x00\x10\x01') ORDER BY k;
-- The same for an Enum without 0.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(Enum8(\'a\' = 1, \'b\' = 2)))), k Int32', '\x0a\x04\x0a\x02\x0a\x00\x10\x01') ORDER BY k;
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(Enum8(\'a\' = 1, \'b\' = 2)))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x01') ORDER BY k;

-- Int32Value into Nullable(Int32): p {}, p { m { w {} } }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(Int32))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x01');

-- A plain field: p { m {} } and p {}, p { m {} }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(x String)), k Int32', '\x0a\x02\x0a\x00\x10\x01');
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(x String)), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01');

-- BoolValue into Nullable(String): p { m { b {} } } and p {}, p { m { b {} } }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(b Nullable(String))), k Int32', '\x0a\x04\x0a\x02\x22\x00\x10\x01');
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(b Nullable(String))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x22\x00\x10\x01');

-- An earlier message is kept: p { m { w { value: 5 } } }, p {} and p { m { w { value: 5 } } }, p { m {} }. No occurrence has it: p {}, p {}.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x06\x0a\x04\x0a\x02\x08\x05\x0a\x00\x10\x01');
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x06\x0a\x04\x0a\x02\x08\x05\x0a\x02\x0a\x00\x10\x01');
SELECT isNull(`p.m`), k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x00\x0a\x00\x10\x01');

-- Three occurrences: p {}, p { m {} }, p { m { w {} } }.
SELECT `p.m`, k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(w Nullable(String))), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x01');

-- A parent mapped to a Tuple column: p {}, p { m { w {} } } and p { z: 3 }, p { m { w {} } }.
SELECT p, k FROM format(ProtobufSingle, 'p Tuple(z Int32, m Nullable(Tuple(w Nullable(String)))), k Int32', '\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x01');
SELECT p, k FROM format(ProtobufSingle, 'p Tuple(z Int32, m Nullable(Tuple(w Nullable(String)))), k Int32', '\x0a\x02\x10\x03\x0a\x04\x0a\x02\x0a\x00\x10\x01');

-- A row that fails in the later occurrence is skipped, the next rows are read: p { z: 3 }, p { m { w { value: 7 } } } / p {}, p { m { w {} } } / p { z: 4 }.
SELECT p, k FROM format(Protobuf, 'p Tuple(z Int32, m Nullable(Tuple(w Nullable(Enum8(\'a\' = 1, \'b\' = 2))))), k Int32', '\x0e\x0a\x02\x10\x03\x0a\x06\x0a\x04\x0a\x02\x08\x07\x10\x01\x0a\x0a\x00\x0a\x04\x0a\x02\x0a\x00\x10\x02\x06\x0a\x02\x10\x04\x10\x03') ORDER BY k SETTINGS input_format_allow_errors_num = 1;

-- A wrapper value mapped to a Tuple, several rows: p { m { w { value: 1 } } } / p { m {} }, p { m { w { value: 2 } } }.
SELECT `p.m`, k FROM format(Protobuf, '`p.m` Nullable(Tuple(w Nullable(Tuple(Int32)))), k Int32', '\x0a\x0a\x06\x0a\x04\x0a\x02\x08\x01\x10\x01\x0e\x0a\x02\x0a\x00\x0a\x06\x0a\x04\x0a\x02\x08\x02\x10\x02') ORDER BY k;

-- A repeated field mapped to a Nullable(Tuple): p { r: 1 r: 2 } and p { r: 1 }, p { r: 2 }; p { r: 1 } and p {}, p { r: 1 }.
SELECT `p.r`, k FROM format(ProtobufSingle, '`p.r` Nullable(Tuple(String, String)), k Int32', '\x0a\x04\x18\x01\x18\x02\x10\x01');
SELECT `p.r`, k FROM format(ProtobufSingle, '`p.r` Nullable(Tuple(String, String)), k Int32', '\x0a\x02\x18\x01\x0a\x02\x18\x02\x10\x01');
SELECT `p.r`, k FROM format(ProtobufSingle, '`p.r` Nullable(Tuple(String, String)), k Int32', '\x0a\x02\x18\x01\x10\x01');
SELECT `p.r`, k FROM format(ProtobufSingle, '`p.r` Nullable(Tuple(String, String)), k Int32', '\x0a\x00\x0a\x02\x18\x01\x10\x01');
-- Several rows: p { r: 1 r: 2 } / p {}, p { r: 3 }.
SELECT `p.r`, k FROM format(Protobuf, '`p.r` Nullable(Tuple(String, String)), k Int32', '\x08\x0a\x04\x18\x01\x18\x02\x10\x01\x08\x0a\x00\x0a\x02\x18\x03\x10\x02') ORDER BY k;

-- An absent message is NULL, a later one fails like a single one: p {} / p { m {} } / p {}, p { m {} } with an Enum without 0.
SELECT isNull(`p.m`), k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(x Enum8(\'a\' = 1, \'b\' = 2))), k Int32', '\x0a\x00\x10\x01');
SELECT isNull(`p.m`), k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(x Enum8(\'a\' = 1, \'b\' = 2))), k Int32', '\x0a\x02\x0a\x00\x10\x01'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT isNull(`p.m`), k FROM format(ProtobufSingle, '`p.m` Nullable(Tuple(x Enum8(\'a\' = 1, \'b\' = 2))), k Int32', '\x0a\x00\x0a\x02\x0a\x00\x10\x01'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
