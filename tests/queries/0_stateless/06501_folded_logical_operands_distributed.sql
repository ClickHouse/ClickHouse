-- Folding a complement changes which arguments of `if` are constant on the shard.
-- The name of the `IN` set in the grouping key must still match the initiator's.
SET optimize_redundant_logical_operands = 1, optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;

SELECT if(number AND NOT number, 'a', 'x') IN ('a', 'b') AS r
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY r;

SELECT if(number OR NOT number, 'a', 'x') IN ('a', 'b') AS r
FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY r;
