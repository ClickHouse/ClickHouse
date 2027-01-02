-- The states of `f...State(x ORDER BY k)` are merged to the same result as the one-shot aggregate:
-- `OrderBy` is applied inside the `State` combinator, as in `fOrderByState`.

SELECT sum(x ORDER BY k LIMIT 2)
FROM values('part UInt8, x UInt8, k UInt8', (1, 1, 1), (1, 3, 3), (2, 2, 2), (2, 4, 4));

SELECT sumOrderByMerge('0 ASC LIMIT 2')(st)
FROM
(
    SELECT part, sumState(x ORDER BY k LIMIT 2) AS st
    FROM values('part UInt8, x UInt8, k UInt8', (1, 1, 1), (1, 3, 3), (2, 2, 2), (2, 4, 4))
    GROUP BY part
);

SELECT finalizeAggregation(st)
FROM
(
    SELECT sumOrderByMergeState('0 ASC LIMIT 2')(st) AS st
    FROM
    (
        SELECT part, sumState(x ORDER BY k LIMIT 2) AS st
        FROM values('part UInt8, x UInt8, k UInt8', (1, 1, 1), (1, 3, 3), (2, 2, 2), (2, 4, 4))
        GROUP BY part
    )
);

SELECT toTypeName(sumState(x ORDER BY k LIMIT 2)) FROM values('x UInt8, k UInt8', (1, 1));

SELECT groupArrayOrderByIfMerge('0 DESC')(st)
FROM
(
    SELECT part, groupArrayIfState(x, x != 3 ORDER BY k DESC) AS st
    FROM values('part UInt8, x UInt8, k UInt8', (1, 1, 1), (1, 3, 3), (2, 2, 2), (2, 4, 4))
    GROUP BY part
);

-- The outermost `If` stays outside of `OrderBy` as well, also above `State`.
SELECT toTypeName(sumStateIf(x, x > 1 ORDER BY k LIMIT 1)), finalizeAggregation(sumStateIf(x, x > 1 ORDER BY k LIMIT 1))
FROM values('x UInt8, k UInt8', (1, 1), (2, 2), (3, 3));

-- `State` under another combinator cannot have `OrderBy` inside it without moving the arguments of the outer combinator.
SELECT sumStateArray([x] ORDER BY k) FROM values('x UInt8, k UInt8', (1, 1)); -- { serverError NOT_IMPLEMENTED }

-- `SimpleState` keeps the final value of the function, so `OrderBy` inside it is rejected as for any function that is not simple.
SELECT sumSimpleState(x ORDER BY k LIMIT 1) FROM values('x UInt8, k UInt8', (1, 1)); -- { serverError BAD_ARGUMENTS }
