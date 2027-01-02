-- Aggregate functions with `Variant` arguments: the conversion of the arguments is looked up by the name
-- the function resolves to, so it applies to a case-insensitive spelling of the name as well as to the
-- function that a NULLS action selects.
-- Expected behaviour: docs/reference/data-types/variant.mdx, section "Aggregate functions with Variant
-- arguments" (`f(variant) == f(CAST(variant AS Nullable(supertype(T1, ..., TN))))`), and
-- docs/reference/functions/window-functions/last_value.mdx for `RESPECT NULLS`.

-- `SUM`, `AVG`, `MIN` and `MAX` are registered in lowercase and are found case-insensitively. They convert
-- the `Variant` argument the way `sum`, `avg`, `min` and `max` do: to `Nullable` of the least common
-- supertype of `Int64` and `Bool`, where `true` becomes 1, and the `NULL` alternative is skipped.
SELECT SUM(v), AVG(v), MIN(v), MAX(v), toTypeName(SUM(v)), toTypeName(AVG(v))
FROM (SELECT arrayJoin([10::Int64::Variant(Int64, Bool), true::Variant(Int64, Bool), NULL::Variant(Int64, Bool)]) AS v);

-- `RESPECT NULLS` selects the associated function before the conversion is looked up. `last_value` handles
-- `Variant` natively, so the result keeps the `Variant` type, and `RESPECT NULLS` returns the `NULL`
-- alternative of the last row of the frame instead of skipping it.
SELECT n, last_value(v) RESPECT NULLS OVER w AS respect_nulls, last_value(v) OVER w AS default_action
FROM (SELECT number AS n, [10::Int64::Variant(Int64, Bool), NULL::Variant(Int64, Bool), true::Variant(Int64, Bool)][number + 1] AS v FROM numbers(3))
WINDOW w AS (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY n;

-- A `Variant` argument makes neither an unknown function name nor an internal-only combinator acceptable
-- in a state type: both are rejected with UNKNOWN_AGGREGATE_FUNCTION.
SELECT CAST(NULL, 'AggregateFunction(nosuchfn, Variant(Int64, String))'); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
SELECT CAST(NULL, 'AggregateFunction(sumNull, Variant(Int64, String))'); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
