-- The element size of a Cap'n Proto list comes from the element type alone, so each mapped type must keep its own
-- width. `docs/reference/formats/CapnProto.mdx`, section "Data types matching", maps `FLOAT32` to `Float32`,
-- `FLOAT64` to `Float64` and `TEXT, DATA` to `String`; the same document says that "a field of an interface type or
-- of the `AnyPointer` type cannot be read or written", so a list of such elements is rejected instead of being read.

SET output_format_parallel_formatting = 0;
SET input_format_parallel_parsing = 0;
SET engine_file_truncate_on_insert = 1;

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = '@0xc4b1e7a93d2f5086; struct M { f32 @0 :List(Float32); f64 @1 :List(Float64); blobs @2 :List(Data); }';

SELECT 'four byte, eight byte and pointer elements';
INSERT INTO FUNCTION file(currentDatabase() || '_06583.capnp', CapnProto, 'f32 Array(Float32), f64 Array(Float64), blobs Array(String)') VALUES ([1.5, -0.25], [0.1, -2.5], ['a', 'a\0b', '']), ([], [], []);
-- `0.1` comes back exactly, so a `Float64` element keeps its eight bytes: four bytes would turn it into
-- 0.10000000149011612. The `Data` element with a zero byte inside comes back whole, so a `Data` element is a pointer
-- to a blob with its own length and not a zero terminated string.
SELECT * FROM file(currentDatabase() || '_06583.capnp', CapnProto, 'f32 Array(Float32), f64 Array(Float64), blobs Array(String)') ORDER BY length(f32);

SELECT 'elements of an interface type';
SET format_schema_message_name = 'I';
SET format_schema = '@0xa7f03d5be1948c62; interface Svc { call @0 () -> (); } struct I { caps @0 :List(Svc); }';
SELECT * FROM format(CapnProto, 'caps Array(String)', ''); -- { serverError CAPN_PROTO_BAD_CAST }

-- A generic parameter that is left unset is `AnyPointer`, which is how a list of `AnyPointer` is reached: writing it
-- in the schema is refused earlier, with `'List(AnyPointer)' is not supported`.
SELECT 'elements of an unset generic parameter';
SET format_schema_message_name = 'A';
SET format_schema = '@0x9e2b5c70a4f18d33; struct Holder(T) { items @0 :List(T); } struct A { h @0 :Holder; }';
SELECT * FROM format(CapnProto, 'h Tuple(items Array(String))', ''); -- { serverError CAPN_PROTO_BAD_CAST }
