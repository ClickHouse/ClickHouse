-- A division of a tuple with a `Decimal` can throw for a zero divisor, so it is not executed on the rows with a NULL divisor
-- if the result is an array, and on the rows that a condition excludes.
-- https://github.com/ClickHouse/ClickHouse/issues/148358

SET short_circuit_function_evaluation = 'enable';

SELECT [(toDecimal32(3, 2), toDecimal32(4, 2))] / n FROM (SELECT arrayJoin([7, NULL]) AS n);
WITH 3::Decimal(9, 2) AS d SELECT [[(d, 4)]] / n, [((d, 1), 4)] / n, [([d], 1)] / n, materialize([(d, 4)]) / n FROM (SELECT arrayJoin([7, NULL]) AS n);

-- A division by a `Float64` zero gives `inf` and does not throw, but the row with a NULL divisor is an empty array too.
SELECT [(3::Decimal(9, 2), 4)] / n::Nullable(Float64) FROM (SELECT arrayJoin([8, NULL]) AS n);

SELECT 'unchanged', [(3, 4)] / n, (3::Decimal(9, 2), 4) / n FROM (SELECT arrayJoin([8, NULL]) AS n);

SELECT if(n != 0, (3::Decimal(9, 2), 4) / n, (0::Decimal(9, 2), 0.)) FROM (SELECT arrayJoin([7, 0]) AS n);
SELECT if(n != 0, [(3::Decimal(9, 2), 4)] / n, []) FROM (SELECT arrayJoin([7, 0]) AS n);
SELECT n = 0 OR ((3::Decimal(9, 2), 4) / n).1 > 0 FROM (SELECT arrayJoin([7, 0]) AS n);

SELECT [(3::Decimal(9, 2), 4)] / n FROM (SELECT arrayJoin([0, NULL]) AS n); -- { serverError ILLEGAL_DIVISION }
