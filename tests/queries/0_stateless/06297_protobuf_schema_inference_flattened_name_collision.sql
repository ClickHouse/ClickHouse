-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format needs the protobuf library, which the fasttest build omits.

-- Schema inference flattens a single-field message `nested.v` into `nested_v` only when no other field takes that name.
SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET describe_compact_output = 1;

-- A top-level `nested_v` next to `Child nested`, in both declaration orders.
SELECT nested_v FROM format(ProtobufSingle, x'102A') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message M { enum E { ZERO = 0; MINIMUM = -32767; } message Child { E v = 1; } Child nested = 1; int32 nested_v = 2; }';
SELECT nested_v FROM format(ProtobufSingle, x'102A') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message M { enum E { ZERO = 0; MINIMUM = -32767; } message Child { E v = 1; } int32 nested_v = 2; Child nested = 1; }';
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { enum E { ZERO = 0; MINIMUM = -32767; } message Child { E v = 1; } Child nested = 1; int32 nested_v = 2; }';
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 nested_v = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 nested_v = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } int32 nested_v = 2; Child nested = 1; }';

-- The sibling `nested_v` is skipped as unsupported: `nested.v` must still be read from `nested`.
DESC format(ProtobufSingle, '') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message M { enum W { Z = 0; BIG = 100000; } message Child { int32 v = 1; } Child nested = 1; W nested_v = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A02080510A08D06') SETTINGS input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1, format_schema = 'syntax = "proto3"; message M { enum W { Z = 0; BIG = 100000; } message Child { int32 v = 1; } Child nested = 1; W nested_v = 2; }';

-- The same names inside a nested message.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } message O { Child nested = 1; int32 nested_v = 2; } O o = 1; int32 k = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A060A02080510071003') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } message O { Child nested = 1; int32 nested_v = 2; } O o = 1; int32 k = 2; }';

-- Two chains that flatten to the same name `a_b_c`.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message X { int32 c = 1; } message Y { X b = 1; } Y a = 1; X a_b = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A040A02080512020807') SETTINGS format_schema = 'syntax = "proto3"; message M { message X { int32 c = 1; } message Y { X b = 1; } Y a = 1; X a_b = 2; }';

-- `a_b_c` (from `a.b.c`) next to a message field `a_b` that would take it.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Z { int32 c = 1; } message Y { Z b = 1; } message X { int32 d = 1; } Y a = 1; X a_b = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A040A02080512020808') SETTINGS format_schema = 'syntax = "proto3"; message M { message Z { int32 c = 1; } message Y { Z b = 1; } message X { int32 d = 1; } Y a = 1; X a_b = 2; }';

-- A repeated single-field message.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } repeated Child nested = 1; int32 nested_v = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208050A0208061007') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } repeated Child nested = 1; int32 nested_v = 2; }';

-- A oneof named `nested_v`, with and without its presence column.
DESC format(ProtobufSingle, '') SETTINGS input_format_protobuf_oneof_presence = 1, format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; oneof nested_v { int32 a = 2; } }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS input_format_protobuf_oneof_presence = 1, format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; oneof nested_v { int32 a = 2; } }';
DESC format(ProtobufSingle, '') SETTINGS input_format_protobuf_oneof_presence = 0, format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; oneof nested_v { int32 a = 2; } }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS input_format_protobuf_oneof_presence = 0, format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; oneof nested_v { int32 a = 2; } }';

-- Fields whose names differ only in case.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message First { int32 x = 1; } message Second { int32 y = 1; } First a = 1; Second A = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A02080512020807') SETTINGS format_schema = 'syntax = "proto3"; message M { message First { int32 x = 1; } message Second { int32 y = 1; } First a = 1; Second A = 2; }';

-- A Google wrapper next to a field named like its flattened name, with `input_format_protobuf_flatten_google_wrappers`.
DESC format(ProtobufSingle, '') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { google.protobuf.Int32Value nested = 1; int32 nested_value = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { google.protobuf.Int32Value nested = 1; int32 nested_value = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051007') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { int32 nested_value = 2; google.protobuf.Int32Value nested = 1; }';

-- The same with both fields repeated.
DESC format(ProtobufSingle, '') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { repeated google.protobuf.Int32Value nested = 1; repeated int32 nested_value = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208050A0208061007') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { repeated google.protobuf.Int32Value nested = 1; repeated int32 nested_value = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208050A0208061007') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { repeated int32 nested_value = 2; repeated google.protobuf.Int32Value nested = 1; }';

-- An explicit `Tuple(x Int32)` for a wrapper is still read and written as the wrapper's value.
SELECT * FROM format(ProtobufSingle, 'nested Tuple(x Int32), k Int32', x'0A0208051007') SETTINGS input_format_protobuf_flatten_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { google.protobuf.Int32Value nested = 1; int32 k = 2; }';
INSERT INTO FUNCTION file(currentDatabase() || '_06297.pb', ProtobufSingle, 'nested Tuple(x Int32), k Int32') SELECT tuple(0), 7 SETTINGS engine_file_truncate_on_insert = 1, output_format_protobuf_nullables_with_google_wrappers = 1, format_schema = 'syntax = "proto3"; import "google/protobuf/wrappers.proto"; message M { google.protobuf.Int32Value nested = 1; int32 k = 2; }';
SELECT hex(raw_blob) FROM file(currentDatabase() || '_06297.pb', RawBLOB);

-- `a_b_c` (from `a.b_c`) next to a message field `a_b` declared first: read as `a.b_c`.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message First { int32 b_c = 1; } message Second { int32 d = 1; } Second a_b = 2; First a = 1; }';
SELECT a.b_c FROM format(ProtobufSingle, x'0A02080512020807') SETTINGS format_schema = 'syntax = "proto3"; message M { message First { int32 b_c = 1; } message Second { int32 d = 1; } Second a_b = 2; First a = 1; }';

-- No other field takes the name: still flattened.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 k = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051003') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 k = 2; }';
