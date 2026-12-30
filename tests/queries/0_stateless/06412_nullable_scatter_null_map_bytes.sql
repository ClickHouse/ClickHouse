-- `arrayFold` scatters the array elements into one part per position. The null map of a `Nullable` column
-- may hold other nonzero bytes than 1 (here `if` reuses its condition), and its `null` subcolumn exposes them;
-- scattering keeps them.

WITH arrayMap(x -> if(x, NULL, toUInt8(7)), materialize([2, 0, 3])) AS a
SELECT arraySum(getSubcolumn(a, 'null')) = arrayFold((s, x) -> s + getSubcolumn(x, 'null'), a, 0::UInt64);

WITH arrayMap(x -> if(x % 3 = 0, NULL, toUInt8(x)), materialize(range(number + 10))) AS a
SELECT
    arraySum(getSubcolumn(a, 'null')) = arrayFold((s, x) -> s + getSubcolumn(x, 'null'), a, 0::UInt64),
    arraySum(x -> ifNull(x, 100), a) = arrayFold((s, x) -> s + ifNull(x, 100), a, 0::UInt64)
FROM numbers(3);

-- Only the parts that receive a NULL get a null map.
WITH arrayMap(x -> if(x = 0, NULL, toUInt8(x)), materialize([0, 1, 2])) AS a
SELECT arrayJoin(arrayFold((acc, x) -> arrayPushBack(acc, dumpColumnStructure(x)), a, emptyArrayString()));
