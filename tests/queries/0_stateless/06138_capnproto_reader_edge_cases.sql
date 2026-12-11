-- Messages made by hand for the corner cases of the Cap'n Proto encoding.
-- The results are the same as with the reference implementation of the format.

SET input_format_parallel_parsing = 0;

SET format_schema_source = 'string';
SET format_schema_message_name = 'Message';
SET format_schema = '
@0xc8b5a2d1e3f40718;
struct Point { x @0 :Int32; y @1 :Int32; }
struct Message { number @0 :Int64; text @1 :Text; point @2 :Point; values @3 :List(Int32); points @4 :List(Point); }
';

-- The struct of a message can be smaller or larger than the struct in the schema.
SELECT 'plain';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000D00000000000000010004002A000000000000000D000000220000000C000000010000000D0000001C0000001100000017000000616263000000000001000000FEFFFFFF0A000000140000001E00000000000000080000000100000003000000040000000500000006000000'));
SELECT 'empty root';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000010000000000000000000000'));
SELECT 'null root';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000010000000000000000000000'));
SELECT 'larger root';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000A00000000000000020005000700000000000000FFFFFFFFFFFFFFFF1100000012000000000000000000000000000000000000000000000000000000050000001200000078000000000000007900000000000000'));

-- A far pointer refers to a pointer in the segment of the object. A double-far pointer refers to two words in a third segment:
-- a far pointer to the object and a pointer that describes it.
SELECT 'far pointer';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000020000000000000000000000010004000100000000000000000000000000000002000000010000000000000000000000000000000000000000000000010000000700000008000000'));
SELECT 'double-far pointer';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('020000000600000002000000020000000000000001000400010000000000000000000000000000000600000001000000000000000000000000000000000000000A0000000200000000000000010000000000000000000000090000000A000000'));
SELECT 'far pointer to a list';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000030000000000000000000000010004000100000000000000000000000000000000000000000000000A000000010000000000000000000000000000000000000001000000140000000100000002000000'));
SELECT 'far pointer to far pointer';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('02000000060000000100000002000000000000000100040001000000000000000000000000000000020000000100000000000000000000000000000000000000020000000200000000000000010000000700000008000000')); -- { serverError INCORRECT_DATA }
SELECT 'far pointer to unknown segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000020000000500000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'far pointer out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000020000000000000000000000010004000100000000000000000000000000000012000000010000000000000000000000000000000000000000000000010000000700000008000000')); -- { serverError INCORRECT_DATA }
SELECT 'double-far pointer out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('020000000600000002000000020000000000000001000400010000000000000000000000000000000E00000001000000000000000000000000000000000000000A0000000200000000000000010000000000000000000000090000000A000000')); -- { serverError INCORRECT_DATA }
SELECT 'double-far pointer, first word is not far';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('02000000060000000200000002000000000000000100040001000000000000000000000000000000060000000100000000000000000000000000000000000000000000000100000000000000010000000000000000000000090000000A000000')); -- { serverError INCORRECT_DATA }
SELECT 'double-far pointer to unknown segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('020000000600000002000000020000000000000001000400010000000000000000000000000000000600000001000000000000000000000000000000000000000A0000000700000000000000010000000000000000000000090000000A000000')); -- { serverError INCORRECT_DATA }

-- A zero pointer that a far pointer refers to is a pointer to an empty struct, not a null pointer.
SELECT 'far pointer to zero, struct';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000020000000000000000000000010004000100000000000000000000000000000002000000010000000000000000000000000000000000000000000000000000000000000000000000'));
SELECT 'far pointer to zero, text';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000020000000000000000000000010004000100000000000000020000000100000000000000000000000000000000000000000000000000000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'far pointer to zero, list';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0100000006000000020000000000000000000000010004000100000000000000000000000000000000000000000000000200000001000000000000000000000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }

-- An object of zero size fits anywhere: a position outside of the segment means the end of the segment.
SELECT 'empty struct out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000A00F00000000000000000000000000000000000000000000'));
SELECT 'empty struct before segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000600000000000000010004000100000000000000000000000000000060F0FFFF0000000000000000000000000000000000000000'));
SELECT 'empty struct, offset -1';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000FCFFFFFF0000000000000000000000000000000000000000'));
SELECT 'empty list out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000060000000000000001000400010000000000000000000000000000000000000000000000A10F0000040000000000000000000000'));
SELECT 'struct out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000A00F00000100000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'struct overruns segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000080000000100000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'list out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000000000000000000005000000240300000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'text out of bounds';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000D00000022030000000000000000000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }

-- A list whose elements take no space cannot be arbitrarily long: a small message would produce a lot of rows.
SELECT 'long list of empty structs';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000007000000000000000100040001000000000000000000000000000000000000000000000000000000000000000100000007000000FCFFFF7F00000000')); -- { serverError INCORRECT_DATA }
SELECT 'long list of void as structs';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000060000000000000001000400010000000000000000000000000000000000000000000000000000000000000001000000F8FFFFFF')); -- { serverError INCORRECT_DATA }
SELECT 'list of empty structs';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000070000000000000001000400010000000000000000000000000000000000000000000000000000000000000001000000070000000C00000000000000'));
SELECT 'list of void as structs';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000000000000000000000000000000000000100000018000000'));
SELECT 'list of void as numbers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000000000000000000005000000180000000000000000000000')); -- { serverError INCORRECT_DATA }

-- A list of numbers can be read as a list of structs and the reverse, as it happens when a schema evolves.
SELECT 'numbers written as structs';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000B00000000000000010004000100000000000000000000000000000000000000000000000500000027000000000000000000000008000000010001000B0000000000000000000000000000000C000000630000000000000000000000'));
SELECT 'numbers written as structs without data';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000009000000000000000100040001000000000000000000000000000000000000000000000005000000170000000000000000000000080000000000010000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'structs written as 8 byte numbers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000001500000001000000020000000300000004000000'));
SELECT 'structs written as 4 byte numbers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000001C00000005000000060000000700000000000000'));
SELECT 'structs written as pointers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000001600000000000000000000000000000000000000'));
SELECT 'structs written as bits';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000070000000000000001000400010000000000000000000000000000000000000000000000000000000000000001000000190000000700000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'numbers written as bits';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000070000000000000001000400010000000000000000000000000000000000000000000000050000001900000000000000000000000700000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'numbers written as 2 byte numbers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000070000000000000001000400010000000000000000000000000000000000000000000000050000001300000000000000000000000100020000000000')); -- { serverError INCORRECT_DATA }
SELECT 'numbers written as 8 byte numbers';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000500000015000000000000000000000001000000020000000300000004000000'));
SELECT 'list of structs overruns its size';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000000F00000008000000010000000100000002000000')); -- { serverError INCORRECT_DATA }
-- The number of elements in the tag of a list of structs has 29 bits: the highest bit of the field is not used.
SELECT 'list of structs with a count above 29 bits';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000000F00000004000080010000000100000002000000'));
SELECT 'list of structs with a tag that is not a struct';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000800000000000000010004000100000000000000000000000000000000000000000000000000000000000000010000000F000000050000000D0000000100000002000000')); -- { serverError INCORRECT_DATA }

-- Pointers of a wrong kind.
SELECT 'text is not terminated';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000007000000000000000100040001000000000000000D0000001A0000000000000000000000000000000000000000000000000000006162630000000000')); -- { serverError INCORRECT_DATA }
SELECT 'empty text without terminator';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000D00000002000000000000000000000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'text is a list of words';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000007000000000000000100040001000000000000000D0000000D0000000000000000000000000000000000000000000000000000006162630000000000')); -- { serverError INCORRECT_DATA }
SELECT 'text is a struct';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000007000000000000000100040001000000000000000C000000010000000000000000000000000000000000000000000000000000006162630000000000')); -- { serverError INCORRECT_DATA }
SELECT 'struct is a list';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000007000000000000000100040001000000000000000000000000000000090000000D000000000000000000000000000000000000000100000002000000')); -- { serverError INCORRECT_DATA }
SELECT 'list is a struct';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00000000070000000000000001000400010000000000000000000000000000000000000000000000040000000100000000000000000000000100000002000000')); -- { serverError INCORRECT_DATA }
SELECT 'struct is a capability';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000006000000000000000100040001000000000000000000000000000000030000000000000000000000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'root is a list';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000002000000010000000D0000000500000000000000')); -- { serverError INCORRECT_DATA }

-- The table of segments.
SELECT 'too many segments';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('00020000000000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'empty first segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('0000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'truncated table';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('02000000010000000100')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT 'truncated segment';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('000000000D00000000000000010004002A000000000000000D000000220000000C000000010000000D0000001C0000001100000017000000616263000000000001000000FEFFFFFF0A000000140000001E00000000000000080000000100000003000000040000000500000006')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT 'two messages';
SELECT * FROM format(CapnProto, 'number Int64, text String, point Tuple(x Int32, y Int32), values Array(Int32), points Array(Tuple(x Int32, y Int32))', unhex('010000000600000002000000000000000000000001000400010000000000000000000000000000000200000001000000000000000000000000000000000000000000000001000000070000000800000000000000010000000000000000000000'));

-- A list of bits cannot be read from a list of structs. If the elements of the list are larger than a bit,
-- the size of the element is ignored, and the data of the list is read as bits.
SET format_schema = '
@0xc8b5a2d1e3f40719;
struct Message { flags @0 :List(Bool); }
';
SELECT 'bits';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('0000000003000000000000000000010001000000190000000500000000000000'));
SELECT 'bits written as bytes';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('00000000030000000000000000000100010000001A0000000500000000000000'));
SELECT 'bits written as 8 byte numbers';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('00000000050000000000000000000100010000001D000000060000000000000001000000000000000100000000000000'));
SELECT 'bits written as structs';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('00000000040000000000000000000100010000000F00000004000000010000000500000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'bits written as pointers';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('00000000030000000000000000000100010000000E0000000000000000000000')); -- { serverError INCORRECT_DATA }
SELECT 'bits written as nothing';
SELECT * FROM format(CapnProto, 'flags Array(Bool)', unhex('000000000200000000000000000001000100000018000000')); -- { serverError INCORRECT_DATA }
