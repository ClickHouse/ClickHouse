-- Argument-type dispatch of the `quantile` / `quantiles` aggregate function factory:
-- the ten basic numeric types, Date, and the six wide integer types.
-- Expected behaviour: the `FunctionDocumentation` registered for `quantile` and `quantiles`
-- in src/AggregateFunctions/AggregateFunctionQuantile.cpp -- both accept any numeric argument
-- type and return the value at the requested level, `quantile` returning Float64 for integers
-- and floats but keeping Date for a Date argument.
-- The five input values fit into the reservoir (capacity 8192), so none of them is sampled
-- away and the levels 0.25, 0.5 and 0.75 land exactly on an element: the results are exact.

-- UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64
SELECT
    'basic numeric',
    quantile(0.5)(CAST(x, 'UInt8')),
    quantile(0.5)(CAST(x, 'UInt16')),
    quantile(0.5)(CAST(x, 'UInt32')),
    quantile(0.5)(CAST(x, 'UInt64')),
    quantile(0.5)(CAST(x, 'Int8')),
    quantile(0.5)(CAST(x, 'Int16')),
    quantile(0.5)(CAST(x, 'Int32')),
    quantile(0.5)(CAST(x, 'Int64')),
    quantile(0.5)(CAST(x, 'Float32')),
    quantile(0.5)(CAST(x, 'Float64'))
FROM (SELECT arrayJoin([10, 20, 30, 40, 50]) AS x);

-- A Date argument keeps the Date return type instead of being widened to Float64.
SELECT 'date', q, toTypeName(q)
FROM
(
    SELECT quantile(0.5)(d) AS q
    FROM (SELECT arrayJoin([toDate('2020-01-01'), toDate('2020-01-03'), toDate('2020-01-05')]) AS d)
);

-- Int128, UInt128, Int256, UInt256, Int512, UInt512
SELECT
    'wide integer',
    quantile(0.5)(CAST(x, 'Int128')),
    quantile(0.5)(CAST(x, 'UInt128')),
    quantile(0.5)(CAST(x, 'Int256')),
    quantile(0.5)(CAST(x, 'UInt256')),
    quantile(0.5)(CAST(x, 'Int512')),
    quantile(0.5)(CAST(x, 'UInt512'))
FROM (SELECT arrayJoin([10, 20, 30, 40, 50]) AS x);

-- `quantiles` dispatches over the same argument types and returns one value per level.
SELECT 'quantiles', quantiles(0.25, 0.75)(CAST(x, 'UInt512'))
FROM (SELECT arrayJoin([10, 20, 30, 40, 50]) AS x);
