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

-- No other field takes the name: still flattened.
DESC format(ProtobufSingle, '') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 k = 2; }';
SELECT * FROM format(ProtobufSingle, x'0A0208051003') SETTINGS format_schema = 'syntax = "proto3"; message M { message Child { int32 v = 1; } Child nested = 1; int32 k = 2; }';
