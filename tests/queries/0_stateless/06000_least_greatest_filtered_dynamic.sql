-- Removed values must not affect comparisons through retained runtime type metadata.
WITH arrayFilter(
    x -> dynamicType(x) = 'UInt64',
    [initializeAggregation('sumState', toUInt64(10))::Dynamic, toUInt64(1)::Dynamic]
) AS a
SELECT least(a, a), greatest(a, a);

WITH arrayFilter(
    x -> dynamicType(x) = 'UInt64',
    [initializeAggregation('sumState', toUInt64(10))::Dynamic(max_types = 0), toUInt64(1)::Dynamic(max_types = 0)]
) AS a
SELECT least(a, a), greatest(a, a);

WITH arrayFilter(
    x -> 0,
    [initializeAggregation('sumState', toUInt64(10))::Dynamic]
) AS a
SELECT least(a, a), greatest(a, a);

-- A serialized outer value must have the same behavior as its materialized contents.
WITH arrayFilter(
    x -> dynamicType(x) = 'UInt64',
    [initializeAggregation('sumState', toUInt64(10))::Dynamic, toUInt64(1)::Dynamic]
)::Dynamic(max_types = 0) AS a
SELECT least(a, a), greatest(a, a);

CREATE TABLE filtered_dynamic (d Dynamic) ENGINE = Memory;
INSERT INTO filtered_dynamic
SELECT if(number = 0, initializeAggregation('sumState', number)::Dynamic, number::Dynamic)
FROM numbers(3);

SELECT least(d, d), greatest(d, d)
FROM filtered_dynamic WHERE dynamicType(d) = 'UInt64'
ORDER BY dynamicElement(d, 'UInt64');

SELECT least(d::Dynamic(max_types = 0), d::Dynamic(max_types = 0)), greatest(d::Dynamic(max_types = 0), d::Dynamic(max_types = 0))
FROM filtered_dynamic WHERE dynamicType(d) = 'UInt64'
ORDER BY dynamicElement(d, 'UInt64');

SELECT least(d, d), greatest(d, d)
FROM filtered_dynamic WHERE dynamicType(d) = 'AggregateFunction(sum, UInt64)'; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE filtered_dynamic;

-- The same retained metadata can occur inside a filtered `JSON` path.
SELECT least(j, j).x, greatest(j, j).x
FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
WHERE dynamicType(j.x) = 'UInt64';
