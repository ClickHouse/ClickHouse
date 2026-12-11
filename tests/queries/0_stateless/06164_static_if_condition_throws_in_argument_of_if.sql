-- In a query that is analyzed without execution, an argument of `if` or `multiIf` can look unreachable
-- because of a placeholder of a scalar subquery, and the exception of its analysis is ignored.
-- The condition of `staticIf` inside such an argument can throw because of a placeholder as well
-- (here: a division by it), and that is before the condition is known. `staticIf` counts from the moment
-- the analysis comes to it, so its restriction (it cannot be used along with a subquery that is not executed)
-- holds here: otherwise the table would get the type of the other argument, and 1000 would be stored as 232 in `UInt8`.

SELECT '-- The query that is executed';
SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x, toTypeName(x);
SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x, toTypeName(x);
SELECT multiIf((SELECT number = 1 FROM numbers(1)), toUInt8(41), (SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x, toTypeName(x);
SELECT arraySum(arrayMap(a -> if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), a), [toUInt8(42)])) AS x, toTypeName(x);

SELECT '-- The structure of a table created from a query';
DROP TABLE IF EXISTS static_if_condition_throws;
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT multiIf((SELECT number = 1 FROM numbers(1)), toUInt8(41), (SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE TABLE static_if_condition_throws ENGINE = Memory AS SELECT arraySum(arrayMap(a -> if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), a), [toUInt8(42)])) AS x; -- { serverError BAD_ARGUMENTS }

SELECT '-- The structure of a view, of the table function';
DROP VIEW IF EXISTS static_if_condition_throws_view;
CREATE VIEW static_if_condition_throws_view AS SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
CREATE VIEW static_if_condition_throws_view AS SELECT multiIf((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x; -- { serverError BAD_ARGUMENTS }
SELECT * FROM view(SELECT if((SELECT number = 0 FROM numbers(1)), staticIf(intDiv(1, assumeNotNull((SELECT number + 1 FROM numbers(1)))) = 1, toUInt64(1000), toUInt8(42)), toUInt8(42)) AS x); -- { serverError BAD_ARGUMENTS }

SELECT '-- Without a subquery, an argument with `staticIf` whose condition throws is still allowed to be unreachable';
CREATE VIEW static_if_condition_throws_view AS SELECT if(0, staticIf(intDiv(1, 0) = 1, toUInt64(1000), 'text'), toUInt8(42)) AS x, multiIf(0, staticIf(intDiv(1, 0) = 1, toUInt64(1000), 'text'), toUInt16(42)) AS y;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_condition_throws_view' ORDER BY position;
SELECT * FROM static_if_condition_throws_view;
DROP VIEW static_if_condition_throws_view;
