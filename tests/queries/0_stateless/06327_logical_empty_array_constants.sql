SELECT arrayMap(x -> or(x, 1), []), arrayMap(x -> and(x, 0), []);
SELECT arrayFilter(x -> x OR 1, []), arrayFilter(x -> x AND 0, []);
SELECT arrayMap(x -> or(x, 1), [0, 1]), arrayMap(x -> and(x, 0), [0, 1]);
