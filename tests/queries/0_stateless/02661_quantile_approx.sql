
-- { echoOn }
with arrayJoin([0, 1, 2, 10]) as x select quantilesGK(100, 0.5, 0.4, 0.1)(x);
with arrayJoin([0, 6, 7, 9, 10]) as x select quantileGK(100, 0.5)(x);

select quantilesGK(10000, 0.25, 0.5, 0.75, 0.0, 1.0, 0, 1)(number + 1) from numbers(1000);
select quantilesGK(10000, 0.01, 0.1, 0.11)(number + 1) from numbers(10);

with number + 1 as col select quantilesGK(10000, 0.25, 0.5, 0.75)(col), count(col), quantilesGK(10000, 0.0, 1.0)(col), sum(col) from numbers(1000);

select quantilesGK(1, 100/1000, 200/1000, 250/1000, 314/1000, 777/1000)(number + 1) from numbers(1000);
select quantilesGK(10, 100/1000, 200/1000, 250/1000, 314/1000, 777/1000)(number + 1) from numbers(1000);
select quantilesGK(100, 100/1000, 200/1000, 250/1000, 314/1000, 777/1000)(number + 1) from numbers(1000);
select quantilesGK(1000, 100/1000, 200/1000, 250/1000, 314/1000, 777/1000)(number + 1) from numbers(1000);
select quantilesGK(10000, 100/1000, 200/1000, 250/1000, 314/1000, 777/1000)(number + 1) from numbers(1000);

SELECT quantileGKMerge(100, 0.5)(x)
FROM
(
    SELECT quantileGKState(100, 0.5)(number + 1) AS x
    FROM numbers(49999)
);

SELECT quantilesGKMerge(100, 0.5, 0.9, 0.99)(x)
FROM
(
    SELECT quantilesGKState(100, 0.5, 0.9, 0.99)(number + 1) AS x
    FROM numbers(49999)
);

select medianGK()(number) from numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

select quantileGK()(number) from numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

select medianGK(100)(number) from numbers(10);
select quantileGK(100)(number) from numbers(10);
select quantileGK(100, 0.5)(number) from numbers(10);
select quantileGK(100, 0.5, 0.75)(number) from numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
select quantileGK('abc', 0.5)(number) from numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
select quantileGK(1.23, 0.5)(number) from numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
select quantileGK(-100, 0.5)(number) from numbers(10); -- { serverError BAD_ARGUMENTS }

select quantilesGK()(number) from numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

select quantilesGK(100)(number) from numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
select quantilesGK(100, 0.5)(number) from numbers(10);
select quantilesGK('abc', 0.5, 0.75)(number) from numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
select quantilesGK(1.23, 0.5, 0.75)(number) from numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
select quantilesGK(-100, 0.5, 0.75)(number) from numbers(10); -- { serverError BAD_ARGUMENTS }

-- NaN is skipped, like in the other quantile functions, and -0 is sorted before 0.
SELECT quantilesGK(100, 0, 0.25, 0.5, 0.75, 1)(x) FROM (SELECT arrayJoin([5., 4., 3., nan, 2., 1.]) AS x);
SELECT quantilesGK(100, 0, 0.25, 0.5, 0.75, 1)(toFloat32(x)) FROM (SELECT arrayJoin([5., 4., 3., reinterpretAsFloat64(toUInt64('18444492273895866368')), 2., 1.]) AS x);
SELECT quantileGK(10000, 0.5)(if(number % 10 = 3, nan, toFloat64(number))) FROM numbers(1000);
SELECT quantileGKMerge(10000, 0.5)(s) FROM (SELECT quantileGKState(10000, 0.5)(if(number % 10 = 3, nan, toFloat64(number))) AS s FROM numbers(1000) GROUP BY number % 4);
SELECT quantilesGK(100, 0, 0.5, 1)(x) FROM (SELECT arrayJoin([0., -0., -0., 0.]) AS x);
SELECT quantilesGK(100, 0, 0.5, 1)(toFloat32(x)) FROM (SELECT arrayJoin([0., -0., -0., 0.]) AS x);
SELECT count() FROM (SELECT quantileGKState(3)(x) FROM (SELECT arrayJoin([nan, 1., reinterpretAsFloat64(toUInt64('18444492273895866368')), 2., 3.]) AS x) INTERSECT DISTINCT SELECT quantileGKState(3)(x) FROM (SELECT arrayJoin([3., 2., 1., nan]) AS x));
SELECT count() FROM (SELECT quantileGKState(100, 0.5)(x) FROM (SELECT arrayJoin([-0., 0., 1., 2.]) AS x) INTERSECT DISTINCT SELECT quantileGKState(100, 0.5)(x) FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS x));
SELECT quantileGK(100, 0.5)(x), quantilesGK(100, 0.1, 0.9)(x), quantileGKOrNull(100, 0.5)(x) FROM (SELECT arrayJoin([nan, reinterpretAsFloat64(toUInt64('18444492273895866368'))]) AS x);
-- A NaN sample in a state written by an older version is dropped when the state is read.
SELECT finalizeAggregation(CAST(unhex('10270000000000007B14AE47E17A843F01000000000000000100000000000000000000000000F87F01000000000000000000000000000000'), 'AggregateFunction(quantileGK(100, 0.5), Float64)'));
SELECT quantileGKMerge(100, 0.5)(s) FROM (SELECT arrayJoin([CAST(unhex('10270000000000007B14AE47E17A843F01000000000000000100000000000000000000000000F87F01000000000000000000000000000000'), 'AggregateFunction(quantileGK(100, 0.5), Float64)'), quantileGKState(100, 0.5)(1.)]) AS s);
-- Its other samples are sorted again, its count is the number of values they hold, and it reads back once written.
SELECT finalizeAggregation(CAST(unhex('10270000000000007B14AE47E17A843F06000000000000000600000000000000000000000000084001000000000000000000000000000000000000000000104001000000000000000000000000000000000000000000144001000000000000000000000000000000000000000000F87F01000000000000000000000000000000000000000000F03F01000000000000000000000000000000000000000000004001000000000000000000000000000000'), 'AggregateFunction(quantilesGK(100, 0, 0.25, 0.5, 0.75, 1), Float64)'));
SELECT finalizeAggregation(CAST(unhex('10270000000000007B14AE47E17A843F04000000000000000300000000000000000000000000144001000000000000000000000000000000000000000000F87F01000000000000000000000000000000000000000000004001000000000000000000000000000000'), 'AggregateFunction(quantilesGK(100, 0, 0.25, 0.5, 0.75, 1), Float64)'));
SELECT finalizeAggregation(CAST(unhex(hex(CAST(unhex('10270000000000009A9999999999C93F0F000000000000000500000000000000000000000000F87F03000000000000000100000000000000000000000000F87F03000000000000000200000000000000000000000000F87F02000000000000000300000000000000000000000000000001000000000000000400000000000000000000000000F87F05000000000000000000000000000000'), 'AggregateFunction(quantileGK(5, 0.5), Float64)'))), 'AggregateFunction(quantileGK(5, 0.5), Float64)'));
-- { echoOff }
