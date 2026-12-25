-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- Protobuf merges the occurrences of a singular message, so a field read into a Tuple column fills the tuple
-- elements in order across them, also when an earlier occurrence of the parent does not have the field.

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message P { repeated int32 r = 1 [packed = false]; } message M { P p = 1; int32 k = 2; }';
SET format_schema_message_name = 'M';

-- { echo }

-- p { r: 1 } / p {}, p { r: 3 }
SELECT `p.r`, k FROM format(Protobuf, '`p.r` Tuple(a String, b String), k Int32', '\x06\x0a\x02\x08\x01\x10\x01\x08\x0a\x00\x0a\x02\x08\x03\x10\x02') ORDER BY k;

-- p { r: 1 r: 2 } / p {}, p { r: 3 }
SELECT `p.r`, k FROM format(Protobuf, '`p.r` Tuple(a String, b String), k Int32', '\x08\x0a\x04\x08\x01\x08\x02\x10\x01\x08\x0a\x00\x0a\x02\x08\x03\x10\x02') ORDER BY k;

-- p { r: 1 } / p {}, p { r: 3 }, p { r: 4 }
SELECT `p.r`, k FROM format(Protobuf, '`p.r` Tuple(a String, b String), k Int32', '\x06\x0a\x02\x08\x01\x10\x01\x0c\x0a\x00\x0a\x02\x08\x03\x0a\x02\x08\x04\x10\x02') ORDER BY k;

-- p { r: 1 } / p { r: 3 }, p {}
SELECT `p.r`, k FROM format(Protobuf, '`p.r` Tuple(a String, b String), k Int32', '\x06\x0a\x02\x08\x01\x10\x01\x08\x0a\x02\x08\x03\x0a\x00\x10\x02') ORDER BY k;

-- A singular field: n { w: 7 } / n {}, n { w: 8 }
SET format_schema = 'syntax = "proto3"; message N { int32 w = 1; } message W { N n = 1; int32 k = 2; }';
SET format_schema_message_name = 'W';
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Tuple(Int32), k Int32', '\x06\x0a\x02\x08\x07\x10\x01\x08\x0a\x00\x0a\x02\x08\x08\x10\x02') ORDER BY k;
