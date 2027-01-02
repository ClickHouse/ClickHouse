-- `OrderBy` under `-ArgMin` / `-ArgMax`: the rows where an argument other than a sort key is NULL are skipped
-- as for the same combinators without `OrderBy`, while the rows with NULL sort keys are ordered.
SELECT
    groupArrayArgMin(v, m) AS plain,
    groupArrayArgMin(v, m ORDER BY k) AS sugared,
    groupArrayOrderByArgMin('0 ASC')(v, k, m) AS direct,
    groupArrayOrderByArgMax('0 ASC')(v, k, m) AS direct_max
FROM values('v Nullable(String), k Int32, m Int32', (NULL, 0, 1), ('a', 1, 2), ('b', 2, 2));

SELECT groupArrayOrderByArgMin('0 ASC NULLS FIRST')(v, k, m)
FROM values('v Nullable(String), k Nullable(Int32), m Int32', (NULL, 0, 1), ('a', NULL, 2), ('b', 2, 2));

SELECT finalizeAggregation(groupArrayOrderByArgMinState('0 DESC')(v, k, m))
FROM values('v Nullable(String), k Int32, m Int32', (NULL, 0, 1), ('a', 1, 2), ('b', 2, 2));

-- A selector key of the type `Nullable(Nothing)` gives NULL as for the function without `OrderBy`.
SELECT groupArrayArgMin(v, NULL) AS plain, groupArrayOrderByArgMin('0 ASC')(v, k, NULL) AS direct
FROM values('v UInt8, k UInt8', (1, 1), (2, 2));

-- FILTER restricts the rows before they are ordered and limited, as does the outermost `If` combinator.
SELECT groupArray(v ORDER BY k LIMIT 2) FILTER (WHERE c)
FROM values('v UInt8, k UInt8, c UInt8', (1, 1, 0), (2, 2, 1), (3, 3, 1));

SELECT groupArrayIf(v, c ORDER BY k DESC LIMIT 2), groupArrayOrderByIf('0 DESC LIMIT 2')(v, k, c)
FROM values('v UInt8, k UInt8, c UInt8', (1, 1, 0), (2, 2, 1), (3, 3, 1), (4, 4, 0));

SELECT count(v ORDER BY k LIMIT 2) FILTER (WHERE c), sum(v ORDER BY k LIMIT 1) FILTER (WHERE c)
FROM values('v UInt8, k UInt8, c Nullable(UInt8)', (1, 1, 0), (2, 2, NULL), (3, 3, 1), (4, 4, 1));

-- The redundant `Distinct` is not removed from a function with `OrderBy`, because duplicates take the places under `LIMIT`.
SELECT minOrderByDistinct('0 ASC LIMIT 2')(v, k)
FROM values('v UInt8, k UInt8', (9, 0), (9, 0), (1, 1))
SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1;

SELECT maxOrderByDistinct('0 DESC LIMIT 2')(v, k)
FROM values('v UInt8, k UInt8', (0, 9), (0, 9), (5, 1))
SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1;

-- A malformed state with a huge size of a value is rejected before the memory is allocated.
SELECT finalizeAggregation(CAST(
    concat(unhex('02F8FFFFFFFFFFFFFFFF01'), repeat('a', 16384))
    AS AggregateFunction(sumOrderBy('0 ASC'), UInt8, UInt8))); -- { serverError TOO_LARGE_STRING_SIZE }
