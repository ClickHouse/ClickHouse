-- The table structure for a schema repeats the fields of a struct in every field that has the type of the struct,
-- so it can be much larger than the schema. The data type of a struct is created once and is shared by all the fields,
-- a structure that is too large is refused without being created, and the name of a type in a message is cut.

SET engine_file_truncate_on_insert = 1;

SET format_schema_source = 'string';
SET format_schema_message_name = 'Message';

SET format_schema = '@0x844f048b15c12dab;
struct Point { x @0 :Int32; y @1 :Int32; }
struct Maybe { union { nothing @0 :Void; value @1 :UInt64; } }
struct Segment { begin @0 :Point; end @1 :Point; width @2 :Maybe; }
struct Message { id @0 :UInt8; first @1 :Segment; second @2 :Segment; origin @3 :Point; segments @4 :List(Segment); weight @5 :Maybe; }';

SELECT 'a struct and a named union in several fields';
DESC format(CapnProto, '');

SELECT 'written and read with this structure';
INSERT INTO FUNCTION file(currentDatabase() || '_06147.capnp', CapnProto) VALUES (1, ((1, 2), (3, 4), 5), ((6, 7), (8, 9), NULL), (10, 11), [((12, 13), (14, 15), 16), ((17, 18), (19, 20), NULL)], 21), (2, ((0, 0), (0, 0), NULL), ((0, 0), (0, 0), 0), (0, 0), [], NULL);
SELECT * FROM file(currentDatabase() || '_06147.capnp', CapnProto) ORDER BY id;
SELECT second.begin.y, first.width, segments.end, weight FROM file(currentDatabase() || '_06147.capnp', CapnProto) ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06147.capnp', CapnProto, 'id UInt8, second Tuple(end Tuple(y Int32)), segments Array(Tuple(width Nullable(UInt64)))') ORDER BY id;

-- Every struct has ten fields of the previous struct: `S3` is a thousand numbers, and `S7` is ten million of them.
SET format_schema = '@0x844f048b15c12dab;
struct S0 { v @0 :UInt8; }
struct S1 { a @0 :S0; b @1 :S0; c @2 :S0; d @3 :S0; e @4 :S0; f @5 :S0; g @6 :S0; h @7 :S0; i @8 :S0; j @9 :S0; }
struct S2 { a @0 :S1; b @1 :S1; c @2 :S1; d @3 :S1; e @4 :S1; f @5 :S1; g @6 :S1; h @7 :S1; i @8 :S1; j @9 :S1; }
struct S3 { a @0 :S2; b @1 :S2; c @2 :S2; d @3 :S2; e @4 :S2; f @5 :S2; g @6 :S2; h @7 :S2; i @8 :S2; j @9 :S2; }
struct S4 { a @0 :S3; b @1 :S3; c @2 :S3; d @3 :S3; e @4 :S3; f @5 :S3; g @6 :S3; h @7 :S3; i @8 :S3; j @9 :S3; }
struct S5 { a @0 :S4; b @1 :S4; c @2 :S4; d @3 :S4; e @4 :S4; f @5 :S4; g @6 :S4; h @7 :S4; i @8 :S4; j @9 :S4; }
struct S6 { a @0 :S5; b @1 :S5; c @2 :S5; d @3 :S5; e @4 :S5; f @5 :S5; g @6 :S5; h @7 :S5; i @8 :S5; j @9 :S5; }
struct S7 { a @0 :S6; b @1 :S6; c @2 :S6; d @3 :S6; e @4 :S6; f @5 :S6; g @6 :S6; h @7 :S6; i @8 :S6; j @9 :S6; }
struct Small { v @0 :UInt8; x @1 :S3; list @2 :List(S3); }
struct Large { v @0 :UInt8; x @1 :S7; }';

SELECT 'a structure of two thousand numbers';
SET format_schema_message_name = 'Small';
SELECT v, countSubstrings(toTypeName(x), 'UInt8'), countSubstrings(toTypeName(list), 'UInt8'), x.c.j.e.v, x.a.b FROM format(CapnProto, unhex('000000000200000000000000010000002A00000000000000'));

SELECT 'a structure of ten million numbers';
SET format_schema_message_name = 'Large';
DESC format(CapnProto, ''); -- { serverError CAPN_PROTO_BAD_TYPE }
SELECT * FROM format(CapnProto, unhex('000000000200000000000000010000002A00000000000000')); -- { serverError CAPN_PROTO_BAD_TYPE }
SELECT 'a part of it';
SELECT v, x.a.b.c.d.e.f.g.v FROM format(CapnProto, 'v UInt8, x Tuple(a Tuple(b Tuple(c Tuple(d Tuple(e Tuple(f Tuple(g Tuple(v UInt8))))))))', unhex('000000000200000000000000010000002A00000000000000'));
SELECT 'its name in a message';
SELECT * FROM format(CapnProto, 'x UInt8', unhex('000000000200000000000000010000002A00000000000000')); -- { serverError CAPN_PROTO_BAD_CAST }

-- The name of this type has no end: `Chain(Text)` contains `Chain(Box(Text))`, which contains `Chain(Box(Box(Text)))`, and so on.
SET format_schema = '@0x844f048b15c12dab; struct Box(T) { value @0 :T; } struct Chain(T) { item @0 :T; next @1 :Chain(Box(T)); } struct Message { v @0 :UInt8; chain @1 :Chain(Text); }';
SET format_schema_message_name = 'Message';
SELECT 'the name of a type that contains itself with other parameters';
SELECT * FROM format(CapnProto, 'chain UInt8', unhex('000000000200000000000000010000002A00000000000000')); -- { serverError CAPN_PROTO_BAD_CAST }
