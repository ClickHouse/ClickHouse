-- The `prune_interval` parameter of `groupConvexHull` must be reported back to combinators and `-State` types.

SELECT groupConvexHullArray(2)([(0., 0.), (1., 0.), (0., 1.)]);
SELECT groupConvexHullArray([(0., 0.), (1., 0.), (0., 1.)]);
SELECT groupConvexHullIf(2)(p, p.1 < 5) FROM (SELECT (toFloat64(number % 7), toFloat64(intDiv(number, 7))) AS p FROM numbers(49));

SELECT toTypeName(groupConvexHullState(3)((0., 0.)));
SELECT toTypeName(groupConvexHullState((0., 0.)));

SELECT finalizeAggregation(s) FROM (SELECT groupConvexHullState(3)(p) AS s FROM (SELECT (toFloat64(number % 5), toFloat64(intDiv(number, 5))) AS p FROM numbers(25)));

-- `prune_interval` does not affect the state representation, so the states with different parameters can be merged.
SELECT groupConvexHullMerge(2)(s) FROM (SELECT groupConvexHullState(5)(p) AS s FROM (SELECT (toFloat64(number % 3), toFloat64(intDiv(number, 3))) AS p FROM numbers(9)));
SELECT groupConvexHullArrayMerge(s) FROM (SELECT groupConvexHullArrayState(2)([(0., 0.), (2., 0.), (0., 2.)]) AS s);
