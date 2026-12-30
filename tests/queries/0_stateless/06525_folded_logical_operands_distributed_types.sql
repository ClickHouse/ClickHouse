-- The initiator resolves `if` before its condition folds, so its type is `LowCardinality(String)`.
-- A shard must resolve the folded query to the same type, also for consumers after `arrayJoin`.
SET enable_analyzer = 1;
SET optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;
SET serialize_query_plan = 0;

SET optimize_redundant_logical_operands = 0;
SELECT groupUniqArray(lowCardinalityIndices(arrayJoin([if(number AND NOT number, 'x', 'a')]))) FROM remote('127.0.0.{1,2}', numbers(3)) SETTINGS prefer_localhost_replica = 0;
SELECT groupUniqArray(toTypeName(arrayJoin([if(number AND NOT number, 'x', 'a')]))) FROM remote('127.0.0.{1,2}', numbers(3));

SET optimize_redundant_logical_operands = 1;
SELECT groupUniqArray(lowCardinalityIndices(arrayJoin([if(number AND NOT number, 'x', 'a')]))) FROM remote('127.0.0.{1,2}', numbers(3)) SETTINGS prefer_localhost_replica = 0;
SELECT groupUniqArray(lowCardinalityIndices(arrayJoin([if(number AND NOT number, 'x', 'a')]))) FROM remote('127.0.0.{1,2}', numbers(3)) SETTINGS prefer_localhost_replica = 1;
SELECT arraySort(groupUniqArray(lowCardinalityKeys(arrayJoin([if(number OR NOT number, 'x', 'a')])))) FROM remote('127.0.0.{1,2}', numbers(3)) SETTINGS prefer_localhost_replica = 0;
SELECT groupUniqArray(toTypeName(arrayJoin([if(number AND NOT number, 'x', 'a')]))) FROM remote('127.0.0.{1,2}', numbers(3));
SELECT toTypeName(if(number AND NOT number, 'x', 'a')) AS t, count() FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY t;
