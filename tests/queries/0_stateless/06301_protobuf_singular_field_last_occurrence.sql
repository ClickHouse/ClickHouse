-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A singular non-message field that occurs more than once keeps only its last occurrence, also over an earlier
-- occurrence of its parent message. An earlier value that does not fit the column does not fail the row, a last one does.

SET format_schema_source = 'string';
SET enable_nullable_tuple_type = 1;

-- { echo }

SET format_schema = 'syntax = "proto3"; message M { sint64 x = 1; int32 y = 2; }', format_schema_message_name = 'M';
-- x: -1, x: 2
SELECT x FROM format(ProtobufSingle, 'x UInt64', unhex('08010804'));
-- x: 2, x: -1
SELECT x FROM format(ProtobufSingle, 'x UInt64', unhex('08040801')); -- { serverError PROTOBUF_BAD_CAST }
SELECT x FROM format(ProtobufSingle, 'x Nullable(UInt64)', unhex('08010804'));
SELECT x FROM format(ProtobufSingle, 'x Nullable(UInt64)', unhex('08040801')); -- { serverError PROTOBUF_BAD_CAST }
-- y: 300, y: 5
SELECT y FROM format(ProtobufSingle, 'y UInt8', unhex('10AC021005'));
-- y: 5, y: 300
SELECT y FROM format(ProtobufSingle, 'y UInt8', unhex('100510AC02')); -- { serverError PROTOBUF_BAD_CAST }

-- Across occurrences of a singular parent message.
SET format_schema = 'syntax = "proto3"; message P { sint64 x = 1; int32 k = 2; } message M { P p = 1; }', format_schema_message_name = 'M';
-- p { x: -1 }, p { x: 2 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A0208010A020804'));
SELECT * FROM format(ProtobufSingle, 'p Tuple(x UInt64, k Int32)', unhex('0A0208010A020804'));
-- p { x: 2 }, p { x: -1 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A0208040A020801')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'p Tuple(x UInt64, k Int32)', unhex('0A0208040A020801')); -- { serverError PROTOBUF_BAD_CAST }
-- p { x: -1 }, p { k: 1 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A0208010A021001')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'p Tuple(x UInt64, k Int32)', unhex('0A0208010A021001')); -- { serverError PROTOBUF_BAD_CAST }

-- A number from a string field: the default of an absent field, '', is not a number either.
SET format_schema = 'syntax = "proto3"; message P { string x = 1; int32 k = 2; } message M { P p = 1; }', format_schema_message_name = 'M';
-- p { x: "-1" }, p { x: "2" k: 1 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A040A022D310A050A01321001'));
-- p { x: "2" }, p { x: "-1" k: 1 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A030A01320A060A022D311001')); -- { serverError PROTOBUF_BAD_CAST }
-- p { k: 1 }, p { x: "2" }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A0210010A030A0132'));
SELECT * FROM format(ProtobufSingle, 'p Tuple(x UInt64, k Int32)', unhex('0A0210010A030A0132'));
-- p { k: 1 }, p { k: 2 }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, `p.k` Int32', unhex('0A0210010A021002')); -- { serverError PROTOBUF_BAD_CAST }
-- p { k: 1 }, p { x: "2" } / p { k: 1 }
SELECT * FROM format(Protobuf, '`p.x` LowCardinality(UInt64), `p.k` Int32', unhex('090A0210010A030A0132040A021001')) SETTINGS allow_suspicious_low_cardinality_types = 1; -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message P { string x = 1; int32 k = 2; } message Q { P p = 1; } message M { Q q = 1; }', format_schema_message_name = 'M';
-- q { p { k: 1 } }, q { p { x: "2" } }
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt64, `q.p.k` Int32', unhex('0A040A0210010A050A030A0132'));
-- q {}, q { p { x: "2" } }
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt64, `q.p.k` Int32', unhex('0A000A050A030A0132'));
-- q {}
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt64, `q.p.k` Int32', unhex('0A00')); -- { serverError PROTOBUF_BAD_CAST }
-- The default of a message under an absent repeated field does not fit either: y: 1 / q { p { x: 2 } }, y: 1
SET format_schema = 'syntax = "proto2"; message P { optional int32 x = 1 [default = 300]; } message Q { optional P p = 1; } message M { repeated Q q = 1; optional int32 y = 2; optional P z = 3; }', format_schema_message_name = 'M';
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt8, y Int32', unhex('1001')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt8, y Int32, `z.x` UInt32', unhex('1001')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, '`q.p.x` UInt8, y Int32', unhex('0A040A0208021001'));
-- A repeated message read after an earlier occurrence kept an error: z { x: 300 }, q { a: 1 } / then z { x: 5 }
SET format_schema = 'syntax = "proto3"; message P { int32 x = 1; } message Q { uint32 a = 1; } message M { P z = 1; repeated Q q = 2; }', format_schema_message_name = 'M';
SELECT * FROM format(ProtobufSingle, '`z.x` UInt8, `q.a` UInt32', unhex('0A0308AC0212020801')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, '`z.x` UInt8, `q.a` UInt32', unhex('0A0308AC02120208010A020805'));
SET format_schema = 'syntax = "proto3"; message S { string x = 1; int32 k = 2; }', format_schema_message_name = 'S';
-- x: "-1", x: "2", k: 1
SELECT * FROM format(ProtobufSingle, 'x UInt64, k Int32', unhex('0A022D310A01321001'));

-- A value that does not fit fails the row through every kind of column of its parent message: p { x: -1 }
SET format_schema = 'syntax = "proto3"; message P { sint64 x = 1; } message M { P p = 1; }', format_schema_message_name = 'M';
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64', unhex('0A020801')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'p Tuple(x UInt64)', unhex('0A020801')); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'p Nullable(Tuple(x UInt64))', unhex('0A020801')); -- { serverError PROTOBUF_BAD_CAST }
SET format_schema = 'syntax = "proto3"; message P { sint64 x = 1; } message M { oneof o { P p = 1; } }', format_schema_message_name = 'M';
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, o Int32', unhex('0A020801')) SETTINGS input_format_protobuf_oneof_presence = 1; -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, '`p.x` UInt64, o Int32', unhex('0A020804')) SETTINGS input_format_protobuf_oneof_presence = 1;

-- A singular field read into a Tuple column: https://github.com/ClickHouse/ClickHouse/issues/142433
SET format_schema = 'syntax = "proto3"; message N { int32 w = 1; } message W { N n = 1; int32 k = 2; }', format_schema_message_name = 'W';
-- n { w: 7 }, n { w: 8 } / n { w: 9 } / n { w: 5 w: 6 }
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Int32, k Int32', '\x0a\x0a\x02\x08\x07\x0a\x02\x08\x08\x10\x01\x06\x0a\x02\x08\x09\x10\x02\x08\x0a\x04\x08\x05\x08\x06\x10\x03') ORDER BY k;
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Tuple(Int32), k Int32', '\x0a\x0a\x02\x08\x07\x0a\x02\x08\x08\x10\x01\x06\x0a\x02\x08\x09\x10\x02\x08\x0a\x04\x08\x05\x08\x06\x10\x03') ORDER BY k;
SELECT `n.w`, k FROM format(Protobuf, '`n.w` Nullable(Tuple(Int32)), k Int32', '\x0a\x0a\x02\x08\x07\x0a\x02\x08\x08\x10\x01\x06\x0a\x02\x08\x09\x10\x02\x08\x0a\x04\x08\x05\x08\x06\x10\x03') ORDER BY k;
SET format_schema = 'syntax = "proto3"; message S { string s = 1; int32 k = 2; }', format_schema_message_name = 'S';
-- s: "ab", s: "c"
SELECT s, k FROM format(Protobuf, 's Tuple(String), k Int32', '\x09\x0a\x02\x61\x62\x0a\x01\x63\x10\x01');
SET format_schema = 'syntax = "proto3"; message E { map<string, int32> m = 1; }', format_schema_message_name = 'E';
-- m { key: "a" value: 1 value: 2 }
SELECT m FROM format(ProtobufSingle, 'm Map(String, Tuple(Int32))', unhex('0A070A016110011002'));

-- An empty Google wrapper, then one with a value: https://github.com/ClickHouse/ClickHouse/issues/142212
SET format_schema = 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; } message R { Int32Value w = 1; int32 k = 2; }', format_schema_message_name = 'R';
-- w { value: 1 } / w {}, w { value: 2 }
SELECT w, k FROM format(Protobuf, 'w Nullable(Tuple(Int32)), k Int32', '\x06\x0a\x02\x08\x01\x10\x01\x08\x0a\x00\x0a\x02\x08\x02\x10\x02') ORDER BY k SETTINGS input_format_protobuf_flatten_google_wrappers = 1;

-- An empty wrapper followed by a value that fits the tuple even though the scalar default does not.
SELECT w FROM format(ProtobufSingle, 'w Nullable(Tuple(Enum8(\'ok\' = 2)))', unhex('0A000A020802')) SETTINGS input_format_protobuf_flatten_google_wrappers = 1;
SET format_schema = 'syntax = "proto3"; package google.protobuf; message StringValue { string value = 1; } message R { StringValue w = 1; }', format_schema_message_name = 'R';
SELECT w FROM format(ProtobufSingle, 'w Nullable(Tuple(UInt64))', unhex('0A000A030A0132')) SETTINGS input_format_protobuf_flatten_google_wrappers = 1;

-- A row that fails in a later occurrence of its parent message is skipped whole: nothing of it reaches the next row.
SET format_schema = 'syntax = "proto3"; message P { string u = 1; int32 k = 2; } message R { P p = 1; }', format_schema_message_name = 'R';
-- p { u: "61f0c404-..." k: 1 }, p { u: "bad" } / p { u: "a7da8f6e-..." }
SELECT * FROM format(Protobuf, 'p Tuple(u UUID, k Int32)', unhex('310A280A2436316630633430342D356362332D313165372D393037622D61363030366164336462613010010A050A03626164280A260A2461376461386636652D316236632D346335352D386630612D336630643263356236653731')) SETTINGS input_format_allow_errors_num = 1;

-- Unchanged: an error that is not a conversion error fails the row, and a repeated field keeps its own rules.
SET format_schema = 'syntax = "proto3"; message S { string u = 1; }', format_schema_message_name = 'S';
-- u: "bad", u: "61f0c404-..."
SELECT * FROM format(ProtobufSingle, 'u UUID', unhex('0A036261640A2436316630633430342D356362332D313165372D393037622D613630303661643364626130')); -- { serverError CANNOT_PARSE_UUID }
SET format_schema = 'syntax = "proto3"; message R { repeated int32 x = 1 [packed = false]; }', format_schema_message_name = 'R';
-- x: 1, x: 2 / x: 1, x: 2, x: 3
SELECT * FROM format(ProtobufSingle, 'x Int32', unhex('08010802'));
SELECT * FROM format(ProtobufSingle, 'x Tuple(Int32, Int32)', unhex('08010802'));
SELECT * FROM format(ProtobufSingle, 'x Tuple(Int32, Int32)', unhex('080108020803')); -- { serverError PROTOBUF_BAD_CAST }
