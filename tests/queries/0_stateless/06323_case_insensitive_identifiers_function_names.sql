-- `enable_case_insensitive_syntax`: names of ordinary, aggregate (with combinators) and window
-- functions are matched ignoring case, in calls and where an identifier names a function. The call is
-- lower-cased, so its result column name is the lower-cased spelling (`ABS(-1)` is named `abs(-1)`). A
-- lambda alias and a column named like a function win ignoring case.

SELECT '-- registered spellings, setting off: the twins of the case-insensitive lines below';
SET enable_case_insensitive_syntax = 0;
SELECT toString(1), toString(1), toString(1) FORMAT TSVWithNames;
SELECT abs(-1), if(1, 2, 3) FORMAT TSVWithNames;
SELECT uniqExact(number), uniqExactIf(number, number > 1), sumIf(number, number > 1), sumIf(number, number > 1) FROM numbers(4);
SELECT finalizeAggregation(sumIfState(number, number > 1)), groupBitXorIf(number, 1) FROM numbers(4);
SELECT row_number() OVER (ORDER BY number), lagInFrame(number) OVER (ORDER BY number) FROM numbers(2);
SELECT multiIf(0, 1, 1, 2, 3), arrayJoin([1, 2]) AS a, tuple(1, 2), 1 AS x, notIn(x, (2, 3));
SELECT multiIf(1, 1, throwIf(1), 2, 3);
SELECT arrayMap(x -> x + 1, [1, 2]);
SELECT arrayMap(toString, [1, 2]), arrayFilter(isNotNull, [1, NULL]), arrayMap(lengthUTF8 | isNotNull, ['ab']);
SELECT arrayMap(arrayMap(_ + 1, _1), [[1, 2], [3]]);
SELECT * FROM (SELECT * APPLY x -> argMax(x, number) FROM (SELECT number, number % 2 AS k FROM numbers(4)) GROUP BY k WITH ROLLUP) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT median(number) FROM numbers(5);
SELECT medianIf(number, number > 1) FROM numbers(5);
SELECT quantileIf(0.5)(number, number > 1) FROM numbers(5);
SELECT groupConcat(toString(number), ',') FROM numbers(3);
WITH x -> x + 1 AS tostring SELECT tostring(1), tostring(1);
SELECT toString(number) FROM remote('127.0.0.2', numbers(2)) ORDER BY 1;
SELECT currentDatabase = currentDatabase();
WITH currentDatabase AS n SELECT n = currentDatabase();
SELECT tostring FROM (SELECT 1 AS tostring);
SELECT toString(number % 2) AS k, count() FROM numbers(4) GROUP BY toString(number % 2) ORDER BY k;

SELECT '-- the wrong-case names are unknown with the setting off';
SELECT TOSTRING(1); -- { serverError UNKNOWN_FUNCTION }
SELECT UNIQEXACT(1); -- { serverError UNKNOWN_FUNCTION }
SELECT sumif(1, 1); -- { serverError UNKNOWN_FUNCTION }
SELECT LAGINFRAME(1) OVER (); -- { serverError UNKNOWN_FUNCTION }
SELECT MEDIAN(1); -- { serverError UNKNOWN_FUNCTION }

SELECT '-- the names are matched ignoring case with the setting on';
SET enable_case_insensitive_syntax = 1;
SELECT TOSTRING(1), ToString(1), tostring(1) FORMAT TSVWithNames;
SELECT ABS(-1), IF(1, 2, 3) FORMAT TSVWithNames;
SELECT UNIQEXACT(number), uniqexactif(number, number > 1), SUMIF(number, number > 1), sumif(number, number > 1) FROM numbers(4);
SELECT finalizeAggregation(SUMIFSTATE(number, number > 1)), GROUPBITXORIF(number, 1) FROM numbers(4);
SELECT ROW_NUMBER() OVER (ORDER BY number), LAGINFRAME(number) OVER (ORDER BY number) FROM numbers(2);
SELECT MULTIIF(0, 1, 1, 2, 3), ARRAYJOIN([1, 2]) AS a, TUPLE(1, 2), 1 AS x, NOTIN(x, (2, 3));
SELECT MULTIIF(1, 1, throwIf(1), 2, 3);
SELECT ARRAYMAP(x -> x + 1, [1, 2]);
SELECT arrayMap(ARRAYMAP(_ + 1, _1), [[1, 2], [3]]);
SELECT * FROM (SELECT * APPLY x -> ARGMAX(x, number) FROM (SELECT number, number % 2 AS k FROM numbers(4)) GROUP BY k WITH ROLLUP) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT MEDIAN(number) FROM numbers(5);
SELECT MEDIANIf(number, number > 1) FROM numbers(5);
SELECT QUANTILEIF(0.5)(number, number > 1) FROM numbers(5);
SELECT GROUPCONCAT(toString(number), ',') FROM numbers(3);

SELECT '-- arguments of an aggregate written in another case';
SELECT anyLast(toTypeName(number)), ANYLAST(toTypeName(number)), argMax(toTypeName(number), 1), ARGMAX(toTypeName(number), 1) FROM numbers(2) GROUP BY number WITH ROLLUP ORDER BY ALL LIMIT 1 SETTINGS group_by_use_nulls = 1;

SELECT '-- a scoped lambda wins over the function of the same name ignoring case';
WITH x -> x + 1 AS tostring SELECT TOSTRING(1), toString(1);

SELECT '-- a query sent to a shard carries the registered name';
SELECT TOSTRING(number) FROM remote('127.0.0.2', numbers(2)) ORDER BY 1;

SELECT '-- niladic functions named by an identifier';
SELECT CURRENTDATABASE = currentDatabase();
WITH CURRENTDATABASE AS n SELECT n = currentDatabase();

SELECT '-- a column named like a function in another case wins';
SELECT TOSTRING FROM (SELECT 1 AS tostring);

SELECT '-- a wrong-case call in GROUP BY';
SELECT TOSTRING(number % 2) AS k, count() FROM numbers(4) GROUP BY TOSTRING(number % 2) ORDER BY k;

SELECT '-- an identifier that names a function as an argument of a higher-order function';
SELECT arrayMap(TOSTRING, [1, 2]), arrayFilter(ISNOTNULL, [1, NULL]), arrayMap(LENGTHUTF8 | isnotnull, ['ab']);

SELECT '-- operators, literals and other syntax that builds a function node without an explicit call';
SELECT 1 != 2, 1 <= 2, (1, 2).1, NOT 1, 1 IS NOT NULL, CASE WHEN 1 THEN 2 ELSE 3 END, 1 NOT IN (2, 3), CAST(1 AS UInt8), EXTRACT(YEAR FROM toDate('2026-01-01')), INTERVAL 1 DAY, 'a' NOT LIKE 'b', 1 BETWEEN 0 AND 2;
SELECT ARRAY[1], [1, 2][1];

SELECT '-- a lambda alias spelled like a keyword or like a registered function, matched ignoring case';
WITH x -> x + 1 AS MyLambda SELECT MyLambda(1), MYLAMBDA(1);
WITH x -> x + 1 AS ToString SELECT TOSTRING(1), toString(1);

SELECT '-- the APPLY column transformer function name';
SELECT * APPLY TOSTRING FROM (SELECT 1 AS a);

SELECT '-- a view inside remote resolves on the shard after the builder lower-cases its function names';
SELECT s FROM remote('127.0.0.2', view(SELECT toString(number) AS s FROM numbers(2))) ORDER BY s;

SELECT '-- not registered in a factory';
SELECT NoSuchFunction(1); -- { serverError UNKNOWN_FUNCTION }
SELECT UNTUPLE((1, 2));
