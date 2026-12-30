SET allow_suspicious_low_cardinality_types = 1;

-- `mapUpdate` keeps the retained entries of the left map unchanged.
SELECT
    arrayMap(v -> 1 / getSubcolumn(v, 'z'), mapValues(mapUpdate(m, r1))),
    arrayMap(v -> 1 / getSubcolumn(v, 'z'), mapValues(mapUpdate(m, r2)))
FROM format(Values,
    'm Map(UInt8, JSON(z LowCardinality(Float64))), r1 Map(UInt8, JSON(z LowCardinality(Float64))), r2 Map(UInt8, JSON(z LowCardinality(Float64)))',
    '({1:\'{"z":-0.0}\', 2:\'{"z":-0.0}\', 3:\'{"z":-0.0}\', 4:\'{"z":-0.0}\'}, {}, {2:\'{"z":1}\'})');

SELECT mapUpdate(m, r)
FROM format(Values, 'm Map(String, Nullable(UInt64)), r Map(String, Nullable(UInt64))',
    '({\'a\':1, \'b\':NULL, \'c\':3, \'d\':4, \'e\':NULL}, {\'b\':20}), ({\'a\':NULL, \'b\':2}, {}), ({}, {\'x\':NULL}), ({\'a\':1, \'b\':2, \'c\':3}, {\'a\':10, \'c\':30})');

SELECT mapUpdate(materialize(map(1, 'a', 2, 'b', 3, 'c', 4, 'd', 5, 'e')), map(2, 'x', 4, 'y'));
SELECT mapUpdate(materialize(map(1, 'a', 2, 'b', 3, 'c', 4, 'd', 5, 'e')), materialize(map(5, 'z')));

SELECT mapUpdate(m, r)
FROM format(Values, 'm Map(UInt64, Variant(UInt64, String)), r Map(UInt64, Variant(UInt64, String))',
    '({1:1, 2:\'b\', 3:3, 4:\'d\', 5:5}, {2:\'x\', 4:4}), ({1:\'a\', 2:2, 3:\'c\'}, {})');
