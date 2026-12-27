-- If the compensated sum is not finite, `sumKahan` returns what `sum` returns, however the rows are added and merged.

SELECT 'no key';
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([inf, 1.]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([1., inf]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([-inf, 1.]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([1.7e308, 1.7e308, 1.]) AS x);

SELECT 'no key, the rows are added in groups of 4, and the last one alone';
SELECT sumKahan(x), sum(x) FROM (SELECT if(number = 0, inf, toFloat64(number)) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT if(number = 5, inf, toFloat64(number)) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT if(number = 11, inf, toFloat64(number)) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT if(number = 12, inf, toFloat64(number)) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT if(number IN (0, 4), 1.7e308, toFloat64(number)) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT toFloat32(if(number = 0, inf, toFloat64(number))) AS x FROM numbers(13));
SELECT sumKahan(x), sum(x) FROM (SELECT toBFloat16(if(number = 0, inf, toFloat64(number))) AS x FROM numbers(13));

SELECT 'Nullable, -If, and both: infinity in a row that is added, then in a row that is skipped';
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([inf, NULL, 1.]) AS x);
SELECT sumKahan(y), sum(y), sumKahanIf(x, c), sumIf(x, c), sumKahanIf(y, c), sumIf(y, c)
FROM (SELECT number % 3 != 1 AS c, if(number = 0, inf, toFloat64(number)) AS x, if(number % 4 = 1, NULL, x) AS y FROM numbers(13));
SELECT sumKahan(y), sum(y), sumKahanIf(x, c), sumIf(x, c), sumKahanIf(y, c), sumIf(y, c)
FROM (SELECT number % 3 != 1 AS c, if(number = 1, inf, toFloat64(number)) AS x, if(number % 4 = 1, NULL, x) AS y FROM numbers(13));

SELECT 'infinity in the first of two blocks';
SELECT sumKahan(x), sum(x), sumKahanIf(x, c), sumIf(x, c)
FROM (SELECT number != 1 AS c, if(number = 0, inf, toFloat64(number)) AS x FROM numbers(24)) SETTINGS max_block_size = 12, max_threads = 1;

SELECT 'finite values, only an intermediate sum overflows';
SELECT sumKahan(x), sum(x) FROM (SELECT multiIf(number IN (4, 9), 1.7e308, number IN (6, 11), -1.7e308, 0.) AS x FROM numbers(12));
SELECT sumKahan(y), sum(y), sumKahanIf(x, c), sumIf(x, c), sumKahanIf(y, c), sumIf(y, c)
FROM (SELECT number != 0 AS c, multiIf(number IN (4, 9), 1.7e308, number IN (6, 11), -1.7e308, 0.) AS x, if(number = 1, NULL, x) AS y FROM numbers(12));

SELECT 'GROUP BY UInt8 and UInt64';
SELECT toUInt8(number % 3) AS k, sumKahan(x), sum(x) FROM (SELECT number, if(number = 500, inf, toFloat64(number)) AS x FROM numbers(1000)) GROUP BY k ORDER BY k;
SELECT number % 3 AS k, sumKahan(x), sum(x) FROM (SELECT number, if(number = 500, inf, toFloat64(number)) AS x FROM numbers(1000)) GROUP BY k ORDER BY k;

SELECT 'GROUP BY, finite values, only the compensated value overflows';
SELECT k, sumKahan(x), sum(x)
FROM values('k UInt64, x Float64', (0, -1.7976931348623155e308), (0, 9.9792015476736e291), (0, 1.7976931348623157e308), (0, 0.), (1, 0.))
GROUP BY k ORDER BY k;

SELECT 'window';
SELECT number, sumKahan(x) OVER w, sum(x) OVER w FROM (SELECT number, if(number = 0, inf, toFloat64(number)) AS x FROM numbers(4))
WINDOW w AS (ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY number;

SELECT 'merge of states';
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [1.]), arrayReduce('sumKahanState', [inf])]) AS s);
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [inf]), arrayReduce('sumKahanState', emptyArrayFloat64())]) AS s);
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [1.7e308]), arrayReduce('sumKahanState', [1.7e308]), arrayReduce('sumKahanState', [1.])]) AS s);

SELECT 'the correction of the largest Float64 overflows';
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([1.7976931348623157e308, 0., 9e291, 9e291, 1.]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([-2.9937604643020797e292, 1.7976931348623157e308, 0., 0.]) AS x);
SELECT hex(sumKahanMergeState(s)) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [1.7976931348623157e308]), arrayReduce('sumKahanState', [9e291]), arrayReduce('sumKahanState', [9e291])]) AS s);
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [-2.9937604643020797e292]), arrayReduce('sumKahanState', [1.7976931348623157e308])]) AS s);

SELECT 'states that older versions wrote for an infinite sum: the compensation is nan or inf';
SELECT finalizeAggregation(s), arrayReduce('sumKahanMerge', [s, arrayReduce('sumKahanState', [1.])])
FROM (SELECT CAST(unhex(arrayJoin(['000000000000F07F000000000000F8FF', '000000000000F07F000000000000F07F'])) AS AggregateFunction(sumKahan, Float64)) AS s);

SELECT 'nan';
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([1., nan, 1.]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT arrayJoin([inf, -inf]) AS x);
SELECT sumKahan(x), sum(x) FROM (SELECT if(number = 0, inf, if(number = 5, -inf, 1.)) AS x FROM numbers(13));
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [inf]), arrayReduce('sumKahanState', [-inf])]) AS s);

SELECT 'finite';
SELECT sumKahan(0.1) FROM numbers(10);
