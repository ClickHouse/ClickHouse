-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- Protobuf input of a Nested data structure whose members are not all mapped to
-- fields of the message type. Two documented rules decide the result:
--   * docs/reference/data-types/nested-data-structures/index.mdx:64
--     "All column arrays of a single nested data structure have the same length."
--   * docs/reference/formats/Protobuf/Protobuf.mdx:51,58 -- a column with no
--     matching field in the message type keeps the data type default.
-- So an unmapped member of a Nested group is backfilled with as many element
-- defaults as the mapped members of the same group hold in that row, and a group
-- with no mapped member at all stays empty.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { uint32 u = 1; repeated N v = 2; message N { uint32 x = 1; } }';

-- `v.x` is mapped to `M.v.x`, `v.q` has no field in `N`. Two rows with different
-- lengths of `v`: row 1 has v.x = [10, 20], row 2 has v.x = [30]. `v.q` must
-- follow the length of its group in each row, so [0, 0] and then [0].
SELECT * FROM format(ProtobufList, 'u UInt32, `v.q` Array(UInt32), `v.x` Array(UInt32)', '\x14\x0a\x0a\x08\x01\x12\x02\x08\x0a\x12\x02\x08\x14\x0a\x06\x08\x02\x12\x02\x08\x1e');

-- The same message type, but now no member of the group `v` is mapped: neither
-- `q` nor `r` is a field of `N`. Nothing carries a length for the group, and the
-- data holds no `v` either, so both arrays take the `Array` default, [].
SELECT * FROM format(ProtobufSingle, 'u UInt32, `v.q` Array(UInt32), `v.r` Array(String)', '\x08\x01');

-- The same with two `v` submessages on the wire: an unmapped group does not read
-- a length out of a field that no column of it is mapped to.
SELECT * FROM format(ProtobufSingle, 'u UInt32, `v.q` Array(UInt32), `v.r` Array(String)', '\x08\x01\x12\x02\x08\x0a\x12\x02\x08\x14');

-- An unmapped scalar column takes the data type default, not an array backfill.
SELECT * FROM format(ProtobufSingle, 'u UInt32, w Int64, `v.x` Array(UInt32)', '\x08\x01\x12\x02\x08\x0a');

-- `lower.a` and `upper.b` are single-member groups: each name is split on the dot,
-- but a group of one member is not a Nested group, so each takes the `Array` default.
SET format_schema = 'syntax = "proto3"; message M { uint32 u = 1; }';
SELECT * FROM format(ProtobufSingle, 'u UInt32, `lower.a` Array(UInt32), `upper.b` Array(UInt32)', '\x08\x07');
