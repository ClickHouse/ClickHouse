-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A singular field that occurs more than once keeps its last value, also when it is read into Tuple(T).

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message N { int32 w = 1; } message W { N n = 1; int32 k = 2; }';
SET format_schema_message_name = 'W';

-- n { w: 7 }, n { w: 8 } / n { w: 9 } / n { w: 5 w: 6 }
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Int32, k Int32', '\x0a\x0a\x02\x08\x07\x0a\x02\x08\x08\x10\x01\x06\x0a\x02\x08\x09\x10\x02\x08\x0a\x04\x08\x05\x08\x06\x10\x03') ORDER BY k;
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Tuple(Int32), k Int32', '\x0a\x0a\x02\x08\x07\x0a\x02\x08\x08\x10\x01\x06\x0a\x02\x08\x09\x10\x02\x08\x0a\x04\x08\x05\x08\x06\x10\x03') ORDER BY k;

SET format_schema = 'syntax = "proto3"; message S { string s = 1; int32 k = 2; }';
SET format_schema_message_name = 'S';

-- s: "ab", s: "c"
SELECT s, k FROM format(Protobuf, 's Tuple(String), k Int32', '\x09\x0a\x02\x61\x62\x0a\x01\x63\x10\x01');
