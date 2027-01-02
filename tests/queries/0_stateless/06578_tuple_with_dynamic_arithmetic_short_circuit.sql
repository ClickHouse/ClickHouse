-- The operation on a `Dynamic` or a `Variant` inside a tuple is chosen by the type of each value, so it can throw for some rows only.
-- It is not executed on the rows that a condition excludes, on the rows with a NULL tuple, and on the rows with a NULL divisor if the result is an array.
-- https://github.com/ClickHouse/ClickHouse/issues/148580
-- https://github.com/ClickHouse/ClickHouse/issues/148696

SET short_circuit_function_evaluation = 'enable';

SELECT [(3::Decimal(9, 2)::Dynamic, 4)] / n FROM (SELECT arrayJoin([7, NULL]) AS n);
SELECT intDivOrZero([(20::Int64::Dynamic, 40)], n) FROM (SELECT arrayJoin([7, NULL]) AS n);
SELECT if(n != 0, (3::Decimal(9, 2)::Dynamic, 4) / n, NULL) FROM (SELECT arrayJoin([7, 0]) AS n);
SELECT if(dynamicType(j.lat) = 'Int64', (j.lat, j.lon) / 2, NULL) FROM format(JSONEachRow, 'id UInt8, j JSON', '{"id":1,"j":{"lat":10,"lon":20}} {"id":2,"j":{"lat":"n/a","lon":5}}');
SELECT if(dynamicType(d) = 'Int64', (d, 4) * 2, NULL), if(dynamicType(d) = 'Int64', (d, 4) % 3, NULL), if(dynamicType(d) = 'Int64', intDiv((d, 4), 3), NULL), if(dynamicType(d) = 'Int64', (d, 4) + (1, 2), NULL), if(dynamicType(d) = 'Int64', (d, 4) - (1, 2), NULL), if(dynamicType(d) = 'Int64', -(d, 4), NULL) FROM (SELECT arrayJoin([10::Int64::Dynamic, 'abc'::Dynamic]) AS d);
SELECT -if(dynamicType(d) = 'Int64', (d, 4), NULL) FROM (SELECT arrayJoin([10::Int64::Dynamic, 'abc'::Dynamic]) AS d);
SELECT if(variantType(v) = 'Int64', (v, 4) / 2, NULL) FROM (SELECT arrayJoin([10::Int64::Variant(Int64, String), 'abc'::Variant(Int64, String)]) AS v);

SELECT (3::Decimal(9, 2)::Dynamic, 4) / 0; -- { serverError ILLEGAL_DIVISION }
