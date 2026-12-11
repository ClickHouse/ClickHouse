-- In a query that is analyzed without execution, an argument of `if` or `multiIf` can look unreachable
-- because of a placeholder of a scalar subquery, and the exception of its analysis is ignored.
-- The analysis of the argument stops at the exception, and it can do so before it is done with `staticIf`:
-- in the condition of `staticIf` (a division by the placeholder), or before it comes to `staticIf` at all.
-- The restriction of `staticIf` (it cannot be used along with a subquery that is not executed) holds there as well:
-- otherwise the table would get the type of the other argument, and 1000 would be stored as 232 in `UInt8`.

SELECT '-- The query that is executed';
SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x, toTypeName(x);
SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x, toTypeName(x);
SELECT if((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, toUInt64(0), 'text'), toUInt8(42)) AS x, toTypeName(x);
SELECT if((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + (SELECT staticIf(1, toUInt64(0), 'text')), toUInt8(42)) AS x, toTypeName(x);
SELECT if((SELECT number = 0 FROM numbers(1)), arraySum(arrayMap(a -> intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, a, 'text'), [toUInt64(0)])), toUInt8(42)) AS x, toTypeName(x);

SELECT '-- The condition of `staticIf` throws';
DROP TABLE IF EXISTS static_if_condition_throws;
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT multiIf((SELECT number = 1 FROM numbers(1)), toUInt8(41), (SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
DROP VIEW IF EXISTS static_if_condition_throws_view;
CREATE VIEW static_if_condition_throws_view AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_condition_throws_view AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x); -- { serverError BAD_ARGUMENTS }

SELECT '-- The exception is thrown before the analysis comes to `staticIf`';
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, toUInt64(0), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, toUInt64(0), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_condition_throws_view AS SELECT if((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, toUInt64(0), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT '-- ... in a subquery and in a lambda';
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + (SELECT staticIf(1, toUInt64(0), 'text')), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), arraySum(arrayMap(a -> intDiv(1000, assumeNotNull((SELECT number + 1 FROM numbers(1)))) + staticIf(1, a, 'text'), [toUInt64(0)])), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT '-- ... with the subquery in another expression';
CREATE VIEW static_if_condition_throws_view AS SELECT (SELECT 1) AS s, if(0, intDiv(1, 0) + staticIf(1, toUInt64(0), 'text'), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- Without a subquery, an argument with `staticIf` that throws is still allowed to be unreachable';
CREATE VIEW static_if_condition_throws_view AS SELECT if(0, staticIf(intDiv(1, 0) = 1, toUInt64(1000), 'text'), toUInt8(42)) AS x, multiIf(0, intDiv(1, 0) + staticIf(1, toUInt64(0), 'text'), toUInt16(42)) AS y;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_condition_throws_view' ORDER BY position;
SELECT * FROM static_if_condition_throws_view;
DROP VIEW static_if_condition_throws_view;
