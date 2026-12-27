-- In the by_values mode a Cap'n Proto enum number maps to the element of the ClickHouse Enum with the same value.
-- A number that the Enum does not contain is rejected, as in the by_names mode.

SET format_schema_source = 'string';
SET format_schema_message_name = 'Message';
SET format_capn_proto_enum_comparising_mode = 'by_values';
SET format_schema = '@0x9ef128e10a8010b6; struct Message { value @0 :EnumType; enum EnumType { one @0; two @1; } }';

SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1)', unhex('000000000200000000000000010000000100000000000000'));
-- 2 is not in the schema, but it is a value of the Enum.
SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1, ''three'' = 2)', unhex('000000000200000000000000010000000200000000000000'));
SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1)', unhex('000000000200000000000000010000000300000000000000')); -- { serverError INCORRECT_DATA }
-- The Enum has a gap at 3: 4 is a value of it, 3 is not.
SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1, ''four'' = 4)', unhex('000000000200000000000000010000000400000000000000'));
SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1, ''four'' = 4)', unhex('000000000200000000000000010000000300000000000000')); -- { serverError INCORRECT_DATA }
SELECT value FROM format(CapnProto, 'value Enum8(''one'' = 0, ''two'' = 1)', unhex('000000000200000000000000010000000001000000000000')); -- { serverError INCORRECT_DATA }
SELECT value FROM format(CapnProto, 'value Enum16(''neg'' = -32768, ''one'' = 0, ''two'' = 1)', unhex('000000000200000000000000010000000080000000000000')); -- { serverError INCORRECT_DATA }
SELECT value FROM format(CapnProto, 'value Array(Enum8(''one'' = 0, ''two'' = 1))', unhex('0000000003000000000000000000010001000000130000000100030000000000')) SETTINGS format_schema = '@0x9ef128e10a8010b6; struct Message { value @0 :List(EnumType); enum EnumType { one @0; two @1; } }'; -- { serverError INCORRECT_DATA }
