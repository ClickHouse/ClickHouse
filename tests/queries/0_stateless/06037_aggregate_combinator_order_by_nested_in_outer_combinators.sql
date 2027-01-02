-- An `OrderBy` combinator under a combinator with its own Nullable trailing arguments (`-ArgMin`, `-ArgMax`, `-If`):
-- the rows where these arguments are NULL are skipped, as without `OrderBy`, while NULL sort keys are still ordered.

SELECT
    groupArrayArgMin(v, m) AS plain,
    groupArrayArgMin(v, m ORDER BY k) AS sugared_outer_orderby,
    groupArrayArgMinOrderBy('0 ASC')(v, m, k) AS direct_outer_orderby,
    groupArrayOrderByArgMin('0 ASC')(v, k, m) AS direct_inner_orderby
FROM values('v String, k Int32, m Nullable(Int32)', ('a', 2, 1), ('b', 1, NULL), ('c', 3, 1));

SELECT
    groupArrayArgMax(v, m) AS plain,
    groupArrayOrderByArgMax('0 DESC')(v, k, m) AS direct_inner_orderby
FROM values('v String, k Int32, m Nullable(Int32)', ('a', 2, 5), ('b', 1, NULL), ('c', 3, 5), ('d', 4, 2));

-- A NULL sort key is still ordered, while a NULL key of `-ArgMin` skips the row.
SELECT groupArrayOrderByArgMin('0 ASC NULLS FIRST')(v, k, m)
FROM values('v String, k Nullable(Int32), m Nullable(Int32)', ('a', 2, 1), ('b', NULL, 1), ('c', 3, NULL), ('d', 1, 1));

-- A Nullable condition of `-If`.
SELECT
    groupArrayIf(v, c ORDER BY k) AS sugared,
    groupArrayOrderByIf('0 ASC NULLS FIRST')(v, k, c) AS direct
FROM values('v String, k Nullable(Int32), c Nullable(UInt8)', ('a', 2, 1), ('b', NULL, 1), ('c', 3, NULL), ('d', 1, 0), ('e', 0, 1));

-- Under `-State`.
SELECT finalizeAggregation(groupArrayOrderByArgMinState('0 ASC')(v, k, m))
FROM values('v String, k Int32, m Nullable(Int32)', ('a', 2, 1), ('b', 1, NULL), ('c', 3, 1));

-- The sort keys are validated also when `OrderBy` is under `-Tuple`.
SET allow_suspicious_types_in_order_by = 0;
SELECT groupArrayOrderByTuple('0 ASC')((x, x + 10), (v, v))
FROM (SELECT number AS x, number::Variant(UInt64, String) AS v FROM numbers(3)); -- { serverError ILLEGAL_COLUMN }

SELECT groupArrayOrderByTuple('0 ASC')((x, x + 10), (v, v))
FROM (SELECT number AS x, 3 - number AS v FROM numbers(3));

SET allow_suspicious_types_in_order_by = 1;
SELECT groupArrayOrderByTuple('0 ASC')((x, x + 10), (v, v))
FROM (SELECT number AS x, number::Variant(UInt64, String) AS v FROM numbers(3));
