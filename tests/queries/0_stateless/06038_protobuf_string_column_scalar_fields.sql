-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf formats are not built in the fast test.

-- A String column matched to a Protobuf field of a scalar type: the text in the column is parsed into
-- the field's type when writing and printed back from it when reading ("If the types of a column and a
-- field of the Protocol Buffers' message are different, then the necessary conversion is applied",
-- docs/reference/formats/Protobuf/Protobuf.mdx).
-- The expected bytes are the Protobuf wire format (https://protobuf.dev/programming-guides/encoding/):
-- the `Protobuf` format writes the length of the message first, then every present field as a key and
-- a value; int32/int64 are varints (a negative value sign-extended to ten bytes), sint32/sint64 are
-- zigzag varints, uint32/uint64 plain varints, fixed32/sfixed32/float are four little-endian bytes,
-- fixed64/sfixed64/double eight, bool and enum are varints. proto3 omits a field holding the default.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { int32 i32 = 1; sint32 s32 = 2; uint32 u32 = 3; int64 i64 = 4; sint64 s64 = 5; uint64 u64 = 6; fixed32 f32 = 7; sfixed32 sf32 = 8; fixed64 f64 = 9; sfixed64 sf64 = 10; float f = 11; double d = 12; bool b = 13; string s = 14; E e = 15; } enum E { ZERO = 0; ONE = 1; }';

SELECT 'i32', hex(formatRow('Protobuf', '-7'::String AS i32));
SELECT 's32', hex(formatRow('Protobuf', '-8'::String AS s32));
SELECT 'u32', hex(formatRow('Protobuf', '9'::String AS u32));
SELECT 'i64', hex(formatRow('Protobuf', '-10'::String AS i64));
SELECT 's64', hex(formatRow('Protobuf', '-11'::String AS s64));
SELECT 'u64', hex(formatRow('Protobuf', '12'::String AS u64));
SELECT 'fixed32', hex(formatRow('Protobuf', '13'::String AS f32));
SELECT 'sfixed32', hex(formatRow('Protobuf', '-14'::String AS sf32));
SELECT 'fixed64', hex(formatRow('Protobuf', '15'::String AS f64));
SELECT 'sfixed64', hex(formatRow('Protobuf', '-16'::String AS sf64));
SELECT 'float', hex(formatRow('Protobuf', '1.5'::String AS f));
SELECT 'double', hex(formatRow('Protobuf', '2.5'::String AS d));
SELECT 'enum', hex(formatRow('Protobuf', 'ONE'::String AS e));

-- A negative value has no encoding in an unsigned field, and the enum takes only its own value names.
SELECT hex(formatRow('Protobuf', '-1'::String AS u32)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', '-1'::String AS u64)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', 'TWO'::String AS e)); -- { serverError PROTOBUF_BAD_CAST }

-- The messages above concatenated, plus b = true and s = 'str', read back into String columns.
SELECT * FROM format(ProtobufSingle, 'i32 String, s32 String, u32 String, i64 String, s64 String, u64 String, f32 String, sf32 String, f64 String, sf64 String, f String, d String, b String, s String, e String', unhex('08F9FFFFFFFFFFFFFFFF01100F180920F6FFFFFFFFFFFFFFFF012815300C3D0D00000045F2FFFFFF490F0000000000000051F0FFFFFFFFFFFFFF5D0000C03F610000000000000440680172037374727801'));

-- Only 'true' and 'false' convert to a bool field, and only 0 and 1 convert back to a String column.
-- A proto2 field has explicit presence, so a field written as 'false' is still on the wire, and an
-- absent field is read as the default declared in the schema ("Ordinary non-nullable mapped columns
-- use the protobuf schema field default (proto2 [default = ...])", the same page of the docs).
SET format_schema = 'syntax = "proto2"; message M { optional int32 i = 1; optional bool b = 13 [default = true]; }';
SELECT 'write true', hex(formatRow('Protobuf', '5'::String AS i, 'true'::String AS b));
SELECT 'write false', hex(formatRow('Protobuf', '5'::String AS i, 'false'::String AS b));
SELECT hex(formatRow('Protobuf', '5'::String AS i, 'yes'::String AS b)); -- { serverError PROTOBUF_BAD_CAST }
SELECT 'read 1', * FROM format(ProtobufSingle, 'i String, b String', unhex('08056801'));
SELECT 'read 0', * FROM format(ProtobufSingle, 'i String, b String', unhex('08056800'));
SELECT 'read absent', * FROM format(ProtobufSingle, 'i String, b String', unhex('0805'));
SELECT * FROM format(ProtobufSingle, 'i String, b String', unhex('08056802')); -- { serverError PROTOBUF_BAD_CAST }

-- A String column has no scalar encoding for a message field, in either direction.
SET format_schema = 'syntax = "proto3"; message M { N n = 1; } message N { int32 y = 1; }';
SELECT hex(formatRow('Protobuf', 'x'::String AS n)); -- { serverError DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD }
SELECT * FROM format(ProtobufSingle, 'n String', unhex('0A020801')); -- { serverError DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD }
