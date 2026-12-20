-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET flatten_nested = 1;
SET format_schema_source = 'string';
SET format_schema_message_name = 'Order';
SET format_schema = 'syntax = "proto3"; message Order { message Item { string name = 1; int32 count = 2; } repeated Item items = 1; int32 items_count = 2; }';

-- Match `items.count` both when collecting later columns and when starting the group.
SELECT * FROM format(ProtobufSingle, 'items Nested(name String, count Int32), items_count Int32', x'0A050A016110030A050A016210041007');
SELECT * FROM format(ProtobufSingle, 'items Nested(count Int32, name String), items_count Int32', x'0A050A016110030A050A016210041007');
SELECT * FROM format(ProtobufSingle, 'items_count Int32, items Nested(name String, count Int32)', x'0A050A016110030A050A016210041007');
SELECT * FROM format(ProtobufSingle, 'items Nested(name String, count Int32)', x'0A050A016110030A050A016210041007');

SELECT hex(formatRow('Protobuf', ['a', 'b'] AS `items.name`, [3, 4] AS `items.count`, 7 AS items_count));
SELECT hex(formatRow('Protobuf', [3, 4] AS `items.count`, ['a', 'b'] AS `items.name`, 7 AS items_count));
SELECT hex(formatRow('Protobuf', 7 AS items_count, ['a', 'b'] AS `items.name`, [3, 4] AS `items.count`));

-- An underscore can still separate a message and its field when there is no exact match.
SELECT * FROM format(ProtobufSingle, 'items_name Array(String), items_count Int32', x'0A050A016110030A050A016210041007');

-- The dotted arrays also round-trip when there is no sibling in the schema.
SET format_schema = 'syntax = "proto3"; message Order { message Item { string name = 1; int32 count = 2; } repeated Item items = 1; }';
SELECT hex(formatRow('Protobuf', ['a', 'b'] AS `items.name`, [3, 4] AS `items.count`));
SELECT * FROM format(ProtobufSingle, 'items Nested(name String, count Int32)', x'0A050A016110030A050A01621004');
