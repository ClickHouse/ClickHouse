-- The initiator resolves `if` before its condition folds, so its type is `LowCardinality(String)`.
-- A shard must resolve the folded query to the same type in `WHERE`, `PREWHERE` and `ARRAY JOIN` too.
SET enable_analyzer = 1;
SET optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;
SET serialize_query_plan = 0, prefer_localhost_replica = 0;

DROP TABLE IF EXISTS t_folded_filter_types;
CREATE TABLE t_folded_filter_types (number UInt64) ENGINE = MergeTree ORDER BY number;
INSERT INTO t_folded_filter_types SELECT number FROM numbers(3);

SET optimize_redundant_logical_operands = 0;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(3)) WHERE toTypeName(arrayJoin([if(number AND NOT number, 'x', 'a')])) = 'LowCardinality(String)';
SELECT groupUniqArray(lowCardinalityIndices(a)) FROM remote('127.0.0.{1,2}', numbers(3)) ARRAY JOIN [if(number AND NOT number, 'x', 'a')] AS a;

SET optimize_redundant_logical_operands = 1;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(3)) WHERE toTypeName(arrayJoin([if(number AND NOT number, 'x', 'a')])) = 'LowCardinality(String)';
SELECT groupUniqArray(lowCardinalityIndices(a)) FROM remote('127.0.0.{1,2}', numbers(3)) ARRAY JOIN [if(number AND NOT number, 'x', 'a')] AS a;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(3)) WHERE lowCardinalityIndices(if(number AND NOT number, 'x', 'a')) = 1;
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_folded_filter_types) PREWHERE lowCardinalityIndices(if(number AND NOT number, 'x', 'a')) = 1;
-- The folded operands in a filter stay plain constants where the types do not change.
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_folded_filter_types) WHERE NOT (number AND NOT number);

DROP TABLE t_folded_filter_types;
