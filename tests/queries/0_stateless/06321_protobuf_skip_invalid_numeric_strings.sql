-- Tags: no-fasttest
-- Tag no-fasttest: the fast test build omits `Protobuf`.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';
SET format_schema = 'syntax = "proto3"; message M { string s = 1; int32 id = 2; }';
SET input_format_allow_errors_ratio = 0;
SET input_format_allow_errors_num = 0;

-- Strict mode rejects the numeric prefix in '12abc'.
SELECT s FROM format(Protobuf, 's Int32', '\x07\x0a\x0512abc\x03\x0a\x015'); -- { serverError PROTOBUF_BAD_CAST }

SET input_format_allow_errors_num = 1;

-- Roll back the already read `id` of the middle row and keep both neighbors.
SELECT id, s FROM format(Protobuf, 'id Int32, s Int32',
    '\x05\x10\x01\x0a\x014\x09\x10\x02\x0a\x0512abc\x05\x10\x03\x0a\x015') ORDER BY id;

-- Skip integer overflow and trailing garbage in a float, including an unread `id`.
SELECT s FROM format(Protobuf, 's Int32', '\x0d\x0a\x0b99999999999\x03\x0a\x016');
SELECT s, id FROM format(Protobuf, 's Float64, id Int32', '\x08\x0a\x041.5x\x10\x01\x05\x0a\x017\x10\x02');

-- Two malformed rows exceed the allowance.
SELECT s FROM format(Protobuf, 's Int32', '\x03\x0a\x01x\x03\x0a\x01y\x03\x0a\x015'); -- { serverError PROTOBUF_BAD_CAST }
