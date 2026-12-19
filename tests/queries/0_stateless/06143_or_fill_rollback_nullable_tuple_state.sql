-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: the failpoint below is system-global, a concurrent test would see the injected throw
-- Tag no-fasttest: the fasttest build is made without fiu, so SYSTEM ENABLE FAILPOINT has no effect

-- `-OrNull` over a Tuple-returning `-State` function. `Tuple` can be inside `Nullable`, so the result
-- type of the combinator is `Nullable(Tuple(AggregateFunction(...)))`: it appends its own null map
-- entry and transfers the nested state into the nested column. A `-Tuple` above it finalizes its
-- elements one after another and undoes the completed ones when a later element throws, so that undo
-- has to pop exactly that null map entry and forward the rest to the nested column. A second
-- `-OrNull` on top returns `Nullable` already, owns no null map entry of its own and has to forward
-- the undo unchanged. Neither shape is reachable outside a finalization that is being rolled back,
-- which the registered failpoint provokes.
-- Expected results: docs/en/sql-reference/aggregate-functions/combinators.md -- `-OrNull` returns
-- NULL when there is nothing to aggregate, and the nested result otherwise.

SYSTEM ENABLE FAILPOINT aggregate_function_state_transfer_throw_after_child;

-- One `-OrNull`, which owns the null map entry of the row that is undone. The inner `-Tuple` has a
-- single element, so the throw can only come from the outer one, after its first element transferred.
SELECT groupArrayStateTupleOrNullTuple((tuple(number), tuple(number))) FROM numbers(2000) SETTINGS max_threads = 1 FORMAT Null; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- Two `-OrNull`: the outer one forwards the undo to the inner one, which pops the null map entry.
SELECT groupArrayStateTupleOrNullOrNullTuple((tuple(number), tuple(number))) FROM numbers(2000) SETTINGS max_threads = 1 FORMAT Null; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- No row reaches the aggregate, so the row that is undone carries the state `-OrNull` default-initialized
-- itself, and the undo must still only pop the null map entry.
SELECT groupArrayStateTupleOrNullTuple((tuple(number), tuple(number))) FROM numbers(0) SETTINGS max_threads = 1 FORMAT Null; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- Also returns the server to a state that injects nothing if an earlier test left a failpoint armed.
SYSTEM DISABLE ALL FAILPOINTS;

-- The same three shapes without the injected throw: every row is accepted, so nothing is NULL and
-- each state holds the 2000 aggregated rows; with no row at all `-OrNull` returns NULL.
SELECT isNull(t.1), isNull(t.2), length(finalizeAggregation(assumeNotNull(t.1).1)), length(finalizeAggregation(assumeNotNull(t.2).1))
FROM (SELECT groupArrayStateTupleOrNullTuple((tuple(number), tuple(number))) AS t FROM numbers(2000)) SETTINGS max_threads = 1;
SELECT isNull(t.1), isNull(t.2), length(finalizeAggregation(assumeNotNull(t.1).1)), length(finalizeAggregation(assumeNotNull(t.2).1))
FROM (SELECT groupArrayStateTupleOrNullOrNullTuple((tuple(number), tuple(number))) AS t FROM numbers(2000)) SETTINGS max_threads = 1;
SELECT isNull(t.1), isNull(t.2)
FROM (SELECT groupArrayStateTupleOrNullTuple((tuple(number), tuple(number))) AS t FROM numbers(0)) SETTINGS max_threads = 1;
