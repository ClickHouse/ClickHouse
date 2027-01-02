-- A struct that contains itself matches a column name with any number of parts.
-- The serializers for the parts are created recursively, so a name with too many parts must end in an exception.

SET format_schema_source = 'string';
SET format_schema = '@0xd9d3a6c9e1f2b3a4; struct Message { x @0 :Node; } struct Node { x @0 :Node; v @1 :UInt8; }';
SET format_schema_message_name = 'Message';

SELECT * FROM format(CapnProto, concat('`', repeat('x.', 12000), 'v` UInt8'), ''); -- { serverError TOO_DEEP_RECURSION }
INSERT INTO FUNCTION file(currentDatabase() || '_06577.capnp', CapnProto, concat('`', repeat('x.', 12000), 'v` UInt8')) SELECT 1; -- { serverError TOO_DEEP_RECURSION }
