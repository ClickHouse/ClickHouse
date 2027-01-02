WITH [toDate(number)::Dynamic, toDate(number + 1)::Dynamic]::Dynamic(max_types = 0) AS a
SELECT countIf(greatest(a, a) = a) FROM numbers(100);

-- A run of identical tags can end inside an array, including on the last row.
WITH arrayMap(x -> if(number = 99 AND x = 31, initializeAggregation('sumState', number)::Dynamic,
    toDate(number + x)::Dynamic), range(32))::Dynamic(max_types = 0) AS a
SELECT greatest(a, toUInt64(0)::Dynamic) FROM numbers(100) FORMAT Null; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH [toDate(number)::Dynamic, toFixedString('a', 7)::Dynamic, toDecimal64(number, 2)::Dynamic]::Dynamic(max_types = 0) AS a
SELECT countIf(least(a, a) = a) FROM numbers(100);

WITH mapFromArrays(range(32), arrayMap(x -> if(x % 2, toDate(number + x)::Dynamic, (number + x)::Dynamic), range(32)))::Dynamic(max_types = 0) AS m
SELECT countIf(greatest(m, m) = m) FROM numbers(100);

WITH mapFromArrays(range(32), arrayMap(x -> if(number = 99 AND x = 31, initializeAggregation('sumState', number)::Dynamic,
    if(x % 2, toDate(number + x)::Dynamic, (number + x)::Dynamic)), range(32)))::Dynamic(max_types = 0) AS m
SELECT count(greatest(m, toUInt64(0)::Dynamic)) FROM numbers(100); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Variable-length keys must leave the scanner positioned at the corresponding value tag.
WITH mapFromArrays(arrayMap(x -> toString(number + x), range(32)), arrayMap(x -> if(number = 99 AND x = 31,
    initializeAggregation('sumState', number)::Dynamic, toDate(x)::Dynamic), range(32)))::Dynamic(max_types = 0) AS m
SELECT count(least(m, toUInt64(0)::Dynamic)) FROM numbers(100); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
