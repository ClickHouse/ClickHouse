-- Arrays of 300000 elements are processed in several chunks, and wide elements make the chunks short; the results must not depend on them.

SELECT arrayDistinct(arrayMap(x -> x % 7, range(300000)));
SELECT arrayDistinct(arrayMap(x -> toString(x % 5), range(300000)));
SELECT arrayDistinct(arrayMap(x -> if(x % 3 = 0, NULL, x % 4), range(300000)));
SELECT arrayDistinct(arrayMap(x -> (x % 3, toString(x % 2)), range(300000)));
SELECT arrayDistinct(CAST(arrayMap(x -> toString(x % 5), range(300000)) AS Array(LowCardinality(String))));
SELECT arrayDistinct(arrayMap(x -> toDecimal256(x % 3, 2), range(300000)));
SELECT arrayDistinct(arrayZip(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) FROM (SELECT arrayMap(x -> toString(x % 3), range(300000)) AS a);

SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(arrayMap(x -> x % 7, range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(arrayMap(x -> if(x % 3 = 0, NULL, x % 4), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(arrayMap(x -> toString(x % 5), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(CAST(arrayMap(x -> toString(x % 5), range(300000)) AS Array(LowCardinality(String)))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(arrayMap(x -> x % 7, range(300000)), arrayMap(x -> toUInt64(x % 3), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateDense(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS r FROM (SELECT arrayMap(x -> toString(x % 3), range(300000)) AS a));

SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(arrayMap(x -> x % 7, range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(arrayMap(x -> if(x % 3 = 0, NULL, x % 4), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(arrayMap(x -> toString(x % 5), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(CAST(arrayMap(x -> toString(x % 5), range(300000)) AS Array(LowCardinality(String)))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(arrayMap(x -> x % 7, range(300000)), arrayMap(x -> toUInt64(x % 3), range(300000))) AS r);
SELECT length(r), arraySum(r), cityHash64(r) FROM (SELECT arrayEnumerateUniq(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS r FROM (SELECT arrayMap(x -> toString(x % 3), range(300000)) AS a));

-- One call over many rows.
SELECT sum(length(arrayDistinct(arrayMap(x -> x % 7, range(number * 3000))))) FROM numbers(100);
SELECT sum(arraySum(arrayEnumerateDense(arrayMap(x -> x % 7, range(number * 3000))))) FROM numbers(100);

-- Many short arrays in one call.
SELECT sum(cityHash64(arrayDistinct(arrayMap(x -> (number + x) % 7, range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayDistinct(arrayMap(x -> if((number + x) % 3 = 0, NULL, (number + x) % 4), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayDistinct(arrayMap(x -> toString((number + x) % 5), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayDistinct(arrayMap(x -> ((number + x) % 3, toString(x % 2)), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayEnumerateDense(arrayMap(x -> (number + x) % 7, range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayEnumerateUniq(arrayMap(x -> toString((number + x) % 5), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayEnumerateDense(arrayMap(x -> if((number + x) % 3 = 0, NULL, (number + x) % 4), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayEnumerateUniq(arrayMap(x -> (number + x) % 7, range(number % 40)), arrayMap(x -> toUInt64(x % 3), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayEnumerateDense(arrayMap(x -> ((number + x) % 3, toString(x % 2)), range(number % 40))))) FROM numbers(200000);
SELECT sum(cityHash64(arrayDistinct(arrayZip(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)))) FROM (SELECT arrayMap(x -> toString((number + x) % 3), range(number % 40)) AS a FROM numbers(20000));

-- Long and short arrays mixed.
SELECT sum(cityHash64(arrayDistinct(arrayMap(x -> (number + x) % 7, range(if(number % 10 = 0, 70000 + number, number % 40)))))) FROM numbers(100);
SELECT sum(cityHash64(arrayEnumerateDense(arrayMap(x -> (number + x) % 7, range(if(number % 10 = 0, 70000 + number, number % 40)))))) FROM numbers(100);
SELECT sum(cityHash64(arrayEnumerateUniq(arrayMap(x -> (number + x) % 7, range(if(number % 10 = 0, 70000 + number, number % 40))), arrayMap(x -> toUInt64(x % 3), range(if(number % 10 = 0, 70000 + number, number % 40)))))) FROM numbers(100);
