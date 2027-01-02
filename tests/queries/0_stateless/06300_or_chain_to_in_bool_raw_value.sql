-- A `Bool` holding a byte other than 0 or 1 must not change the result when a comparison chain is rewritten to `IN` or `NOT IN`.

SET enable_analyzer = 1;

SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;

WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 1 OR b = 0 OR b = 5, b != 1 AND b != 0 AND b != 5;
WITH materialize(toNullable(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 1 AND b != 0 AND b != 5;
WITH materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(true) AS b SELECT b = 1 OR b = 2 OR b = 3, b != 1 AND b != 2 AND b != 3;
WITH reinterpret(unhex('02'), 'Bool') AS b, materialize(toUInt8(2)) AS x SELECT x = b OR x = 3 OR x = 4, x != b AND x != 3 AND x != 4;
WITH materialize((reinterpret(unhex('02'), 'Bool'), toUInt8(1))) AS t
SELECT t = (2, 1) OR t = (3, 1) OR t = (4, 1), t != (2, 1) AND t != (3, 1) AND t != (4, 1);
WITH reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)') AS b, materialize(toUInt8(2)) AS x
SELECT x = b OR x = 3 OR x = 4, x != b AND x != 3 AND x != 4;
WITH materialize((toUInt8(1), reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = (1, 2) OR t = (1, 3) OR t = (1, true), t != (1, 2) AND t != (1, 3) AND t != (1, true);
WITH (reinterpret(unhex('02'), 'Bool'), toUInt8(1)) AS c, materialize((toUInt8(2), toUInt8(1))) AS x
SELECT x = c OR x = (3, 1) OR x = (true, 1), x != c AND x != (3, 1) AND x != (true, 1);
WITH materialize([reinterpret(unhex('02'), 'Bool')]) AS a SELECT a = [2] OR a = [3] OR a = [4], a != [2] AND a != [3] AND a != [4];
WITH materialize((reinterpret(unhex('02'), 'Bool'), nan)) AS t
SELECT t = (2, nan) OR t = (3, 1.0) OR t = (4, 2.0), t != (2, nan) AND t != (3, 1.0) AND t != (4, 2.0);
WITH materialize((reinterpret(unhex('02'), 'Bool'), nan)) AS t
SELECT t = (2, 'nan') OR t = (3, 1.0) OR t = (4, 2.0), t != (2, 'nan') AND t != (3, 1.0) AND t != (4, 2.0);
WITH materialize(('a', reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = ('a', 2) OR t = ('b', 3) OR t = ('c', 4), t != ('a', 2) AND t != ('b', 3) AND t != ('c', 4);
WITH materialize((reinterpret(unhex('02'), 'Bool'), 'a')) AS t
SELECT t = (2, toFixedString('a', 2)) OR t = (3, toFixedString('b', 2)) OR t = (4, toFixedString('c', 2)),
    t != (2, toFixedString('a', 2)) AND t != (3, toFixedString('b', 2)) AND t != (4, toFixedString('c', 2));
WITH materialize((toUInt8(1), (reinterpret(unhex('02'), 'Bool'), toLowCardinality('a')))) AS t
SELECT t = (1, (2, toFixedString('a', 2))) OR t = (1, (3, toFixedString('b', 2))) OR t = (1, (4, toFixedString('c', 2))),
    t != (1, (2, toFixedString('a', 2))) AND t != (1, (3, toFixedString('b', 2))) AND t != (1, (4, toFixedString('c', 2)));
WITH materialize((reinterpret(unhex('02'), 'Bool'), 'a')) AS t
SELECT t = (2, toNullable(toFixedString('a', 2))) OR t = (3, 'b') OR t = (4, 'c'),
    t != (2, toNullable(toFixedString('a', 2))) AND t != (3, 'b') AND t != (4, 'c');
WITH materialize((reinterpret(unhex('02'), 'Bool'), toFixedString('a', 2))) AS t
SELECT t = (2, toFixedString('a', 4)) OR t = (3, toFixedString('b', 4)) OR t = (4, toFixedString('c', 4)),
    t != (2, toFixedString('a', 4)) AND t != (3, toFixedString('b', 4)) AND t != (4, toFixedString('c', 4));
WITH materialize((reinterpret(unhex('02'), 'Bool'), ['a'])) AS t
SELECT t = (2, [toFixedString('a', 2)]) OR t = (3, [toFixedString('b', 2)]) OR t = (4, [toFixedString('c', 2)]),
    t != (2, [toFixedString('a', 2)]) AND t != (3, [toFixedString('b', 2)]) AND t != (4, [toFixedString('c', 2)]);
WITH materialize((reinterpret(unhex('02'), 'Bool'), toFixedString('ab', 2))) AS t
SELECT t = (2, 'ab') OR t = (3, 'bc') OR t = (4, 'cd'), t != (2, 'ab') AND t != (3, 'bc') AND t != (4, 'cd');
WITH materialize((reinterpret(unhex('02'), 'Bool'), map('k', 'a'))) AS t
SELECT t = (2, map('k', toFixedString('a', 2))) OR t = (3, map('k', toFixedString('b', 2))) OR t = (4, map('k', toFixedString('c', 2))),
    t != (2, map('k', toFixedString('a', 2))) AND t != (3, map('k', toFixedString('b', 2))) AND t != (4, map('k', toFixedString('c', 2)));
WITH materialize((toUInt64(1), true)) AS t
SELECT t = (1, true) OR t = (2, false) OR t = (3, true), t != (1, true) AND t != (2, false) AND t != (3, true);
WITH materialize((toUInt64(1), reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = (1, true) OR t = (2, false) OR t = (3, true), t != (1, true) AND t != (2, false) AND t != (3, true);

SET optimize_min_equality_disjunction_chain_length = 100, optimize_min_inequality_conjunction_chain_length = 100;

WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 1 OR b = 0 OR b = 5, b != 1 AND b != 0 AND b != 5;
WITH materialize(toNullable(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 1 AND b != 0 AND b != 5;
WITH materialize(true) AS b SELECT b = 1 OR b = 2 OR b = 3, b != 1 AND b != 2 AND b != 3;
WITH reinterpret(unhex('02'), 'Bool') AS b, materialize(toUInt8(2)) AS x SELECT x = b OR x = 3 OR x = 4, x != b AND x != 3 AND x != 4;
WITH materialize((reinterpret(unhex('02'), 'Bool'), toUInt8(1))) AS t
SELECT t = (2, 1) OR t = (3, 1) OR t = (4, 1), t != (2, 1) AND t != (3, 1) AND t != (4, 1);
WITH reinterpret(unhex('02'), 'SimpleAggregateFunction(any, Bool)') AS b, materialize(toUInt8(2)) AS x
SELECT x = b OR x = 3 OR x = 4, x != b AND x != 3 AND x != 4;
WITH materialize((toUInt8(1), reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = (1, 2) OR t = (1, 3) OR t = (1, true), t != (1, 2) AND t != (1, 3) AND t != (1, true);
WITH (reinterpret(unhex('02'), 'Bool'), toUInt8(1)) AS c, materialize((toUInt8(2), toUInt8(1))) AS x
SELECT x = c OR x = (3, 1) OR x = (true, 1), x != c AND x != (3, 1) AND x != (true, 1);
WITH materialize([reinterpret(unhex('02'), 'Bool')]) AS a SELECT a = [2] OR a = [3] OR a = [4], a != [2] AND a != [3] AND a != [4];
WITH materialize((reinterpret(unhex('02'), 'Bool'), nan)) AS t
SELECT t = (2, nan) OR t = (3, 1.0) OR t = (4, 2.0), t != (2, nan) AND t != (3, 1.0) AND t != (4, 2.0);
WITH materialize((reinterpret(unhex('02'), 'Bool'), nan)) AS t
SELECT t = (2, 'nan') OR t = (3, 1.0) OR t = (4, 2.0), t != (2, 'nan') AND t != (3, 1.0) AND t != (4, 2.0);
WITH materialize(('a', reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = ('a', 2) OR t = ('b', 3) OR t = ('c', 4), t != ('a', 2) AND t != ('b', 3) AND t != ('c', 4);
WITH materialize((reinterpret(unhex('02'), 'Bool'), 'a')) AS t
SELECT t = (2, toFixedString('a', 2)) OR t = (3, toFixedString('b', 2)) OR t = (4, toFixedString('c', 2)),
    t != (2, toFixedString('a', 2)) AND t != (3, toFixedString('b', 2)) AND t != (4, toFixedString('c', 2));
WITH materialize((toUInt8(1), (reinterpret(unhex('02'), 'Bool'), toLowCardinality('a')))) AS t
SELECT t = (1, (2, toFixedString('a', 2))) OR t = (1, (3, toFixedString('b', 2))) OR t = (1, (4, toFixedString('c', 2))),
    t != (1, (2, toFixedString('a', 2))) AND t != (1, (3, toFixedString('b', 2))) AND t != (1, (4, toFixedString('c', 2)));
WITH materialize((reinterpret(unhex('02'), 'Bool'), 'a')) AS t
SELECT t = (2, toNullable(toFixedString('a', 2))) OR t = (3, 'b') OR t = (4, 'c'),
    t != (2, toNullable(toFixedString('a', 2))) AND t != (3, 'b') AND t != (4, 'c');
WITH materialize((reinterpret(unhex('02'), 'Bool'), toFixedString('a', 2))) AS t
SELECT t = (2, toFixedString('a', 4)) OR t = (3, toFixedString('b', 4)) OR t = (4, toFixedString('c', 4)),
    t != (2, toFixedString('a', 4)) AND t != (3, toFixedString('b', 4)) AND t != (4, toFixedString('c', 4));
WITH materialize((reinterpret(unhex('02'), 'Bool'), ['a'])) AS t
SELECT t = (2, [toFixedString('a', 2)]) OR t = (3, [toFixedString('b', 2)]) OR t = (4, [toFixedString('c', 2)]),
    t != (2, [toFixedString('a', 2)]) AND t != (3, [toFixedString('b', 2)]) AND t != (4, [toFixedString('c', 2)]);
WITH materialize((reinterpret(unhex('02'), 'Bool'), toFixedString('ab', 2))) AS t
SELECT t = (2, 'ab') OR t = (3, 'bc') OR t = (4, 'cd'), t != (2, 'ab') AND t != (3, 'bc') AND t != (4, 'cd');
WITH materialize((reinterpret(unhex('02'), 'Bool'), map('k', 'a'))) AS t
SELECT t = (2, map('k', toFixedString('a', 2))) OR t = (3, map('k', toFixedString('b', 2))) OR t = (4, map('k', toFixedString('c', 2))),
    t != (2, map('k', toFixedString('a', 2))) AND t != (3, map('k', toFixedString('b', 2))) AND t != (4, map('k', toFixedString('c', 2)));
WITH materialize((toUInt64(1), true)) AS t
SELECT t = (1, true) OR t = (2, false) OR t = (3, true), t != (1, true) AND t != (2, false) AND t != (3, true);
WITH materialize((toUInt64(1), reinterpret(unhex('02'), 'Bool'))) AS t
SELECT t = (1, true) OR t = (2, false) OR t = (3, true), t != (1, true) AND t != (2, false) AND t != (3, true);

-- A string compared with a `Bool` is parsed with `bool_true_representation`, so the chain is kept.
SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;
WITH materialize(true) AS b SELECT b = '2' OR b = 3 OR b = 4, b != '2' AND b != 3 AND b != 4 SETTINGS bool_true_representation = '2';
WITH materialize((true, toUInt8(1))) AS t
SELECT t = ('2', 1) OR t = (3, 1) OR t = (4, 1), t != ('2', 1) AND t != (3, 1) AND t != (4, 1) SETTINGS bool_true_representation = '2';
WITH materialize(('a', (true, 'b'))) AS t
SELECT t = ('a', ('2', 'b')) OR t = ('a', (3, 'b')) OR t = ('a', (4, 'b')), t != ('a', ('2', 'b')) AND t != ('a', (3, 'b')) AND t != ('a', (4, 'b'))
SETTINGS bool_true_representation = '2';

-- A chain on a tuple of `Bool` and `UInt8`, or with `Bool` constants, is still rewritten to `IN` and `NOT IN`.
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt8(1), true)) AS t SELECT t = (1, true) OR t = (2, false) OR t = (3, true));
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt8(1), toUInt8(1))) AS t SELECT t = (1, true) OR t = (2, false) OR t = (3, true));
SELECT countIf(explain LIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt8(1), true)) AS t SELECT t != (1, true) AND t != (2, false) AND t != (3, true));
SELECT countIf(explain LIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt8(1), toUInt8(1))) AS t SELECT t != (1, true) AND t != (2, false) AND t != (3, true));

-- The same when another element of the tuple is converted.
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt64(1), true)) AS t SELECT t = (1, true) OR t = (2, false) OR t = (3, true));
SELECT countIf(explain LIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt64(1), true)) AS t SELECT t != (1, true) AND t != (2, false) AND t != (3, true));

-- The same with a string compared with a string next to the `Bool`, also in a nested tuple.
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize(('a', true)) AS t SELECT t = ('a', true) OR t = ('b', false) OR t = ('c', true));
SELECT countIf(explain LIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE
WITH materialize(('a', true)) AS t SELECT t != ('a', true) AND t != ('b', false) AND t != ('c', true));
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toUInt8(1), ('a', true))) AS t SELECT t = (1, ('a', true)) OR t = (2, ('b', false)) OR t = (3, ('c', true)));
SELECT countIf(explain LIKE '%function_name: in,%') FROM (EXPLAIN QUERY TREE
WITH materialize((toFixedString('ab', 2), true)) AS t SELECT t = ('ab', true) OR t = ('bc', false) OR t = ('cd', true));

-- A tuple comparison is NULL where a `Nullable` element is NULL, so the chain on such a tuple is kept.
SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;
WITH materialize(CAST((NULL, 1), 'Tuple(Nullable(Bool), UInt8)')) AS t
SELECT NOT (t = (0, 1) OR t = (1, 1) OR t = (2, 1)), t != (0, 1) AND t != (1, 1) AND t != (2, 1);
