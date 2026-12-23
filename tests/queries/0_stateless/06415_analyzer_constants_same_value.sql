-- The analyzer finds an expression in `GROUP BY` only when its constants are the same values.
-- `compareAt` is zero for `0.` and `-0.`, but `cityHash64` gives other results for them.

SET enable_analyzer = 1;

SELECT cityHash64(number, -0.) FROM numbers(1) GROUP BY cityHash64(number, 0.); -- { serverError NOT_AN_AGGREGATE }
SELECT count() FROM numbers(3) GROUP BY cityHash64(number, 0.) HAVING cityHash64(number, -0.) != 0; -- { serverError NOT_AN_AGGREGATE }
SELECT cityHash64(number, CAST(toUInt64(1), 'Dynamic')) FROM numbers(1) GROUP BY cityHash64(number, CAST(toUInt8(1), 'Dynamic')); -- { serverError NOT_AN_AGGREGATE }

-- The same constants match.
SELECT cityHash64(number, -0.) = cityHash64(toUInt64(0), -0.) FROM numbers(1) GROUP BY cityHash64(number, -0.);
SELECT cityHash64(number, CAST(toUInt8(1), 'Dynamic')) = cityHash64(toUInt64(0), CAST(toUInt8(1), 'Dynamic')) FROM numbers(1) GROUP BY cityHash64(number, CAST(toUInt8(1), 'Dynamic'));
SELECT concat(toString(number), toString('{"a" : 1}'::JSON)) FROM numbers(1) GROUP BY concat(toString(number), toString('{"a" : 1}'::JSON));
SELECT finalizeAggregation(initializeAggregation('sumState', number + 1)) + finalizeAggregation(initializeAggregation('sumState', toUInt64(2))) FROM numbers(1) GROUP BY number + 1;

-- Equal constants match also if their columns store them in other ways: the sliced array keeps the unused `String` variant
-- of `Dynamic`, and the extracted `JSON` object keeps the unused path `b`.
SELECT cityHash64(number, arraySlice(CAST([toUInt8(1), 'a'], 'Array(Dynamic)'), 1, 1)) FROM numbers(1) GROUP BY cityHash64(number, CAST([toUInt8(1)], 'Array(Dynamic)'));
SELECT tuple(number, arrayElement(CAST(['{"a":1}', '{"b":1}'], 'Array(JSON)'), 1)) FROM numbers(1) GROUP BY tuple(number, CAST('{"a":1}', 'JSON'));
