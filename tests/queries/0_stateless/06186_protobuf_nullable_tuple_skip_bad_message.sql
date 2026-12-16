-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; repeated int32 t = 2; }';
SET input_format_allow_errors_num = 1;
SET enable_nullable_tuple_type = 1;

-- The second message is skipped: 7, the first value of its `t`, is not in the Enum.
SELECT x, t FROM format(Protobuf, 'x Int32, t Tuple(Enum8(\'z\' = 0, \'a\' = 1), Enum8(\'z\' = 0, \'a\' = 1))', '\x06\x08\x01\x10\x01\x10\x01\x04\x08\x02\x10\x07');
SELECT x, t FROM format(Protobuf, 'x Int32, t Nullable(Tuple(Enum8(\'z\' = 0, \'a\' = 1), Enum8(\'z\' = 0, \'a\' = 1)))', '\x06\x08\x01\x10\x01\x10\x01\x04\x08\x02\x10\x07');
-- A good message after the skipped one.
SELECT x, t FROM format(Protobuf, 'x Int32, t Nullable(Tuple(Enum8(\'z\' = 0, \'a\' = 1), Enum8(\'z\' = 0, \'a\' = 1)))', '\x06\x08\x01\x10\x01\x10\x01\x04\x08\x02\x10\x07\x06\x08\x03\x10\x01\x10\x00') ORDER BY x;
-- Each value of `t` is one element of the array; the second element of the second message is bad.
SELECT x, t FROM format(Protobuf, 'x Int32, t Array(Nullable(Tuple(Enum8(\'z\' = 0, \'a\' = 1))))', '\x06\x08\x01\x10\x01\x10\x01\x06\x08\x02\x10\x01\x10\x07');
