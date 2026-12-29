-- A `topK` state keeps `String` keys in a buffer of 128 bytes inside the state, and in an arena above that size.
-- The queries keep keys below, at and above that size, and take the states through eviction, merge and serialization.

SELECT 'many groups with a few short keys';
SELECT count(), sum(length(t)), arraySort(groupUniqArrayArray(t))
FROM (SELECT number % 1000 AS g, topKWeighted(5)(toString(number % 3), number % 7 + 1) AS t FROM numbers(100000) GROUP BY g);

SELECT 'keys that fill the buffer exactly, and an empty key';
SELECT arraySort(arrayMap(x -> (length(x), substring(x, 1, 1)), topK(10)(k)))
FROM (SELECT arrayJoin([repeat('a', 64), repeat('b', 64), '', repeat('a', 64), '']) AS k);

SELECT 'a long key first, then short keys that cross the size of the buffer, and a key above the largest arena block';
SELECT arraySort(arrayMap(x -> (length(x), substring(x, 1, 1)), topK(10)(k)))
FROM (SELECT arrayJoin([repeat('c', 129), repeat('d', 40), repeat('e', 40), repeat('f', 40), repeat('g', 40), repeat('h', 70000), 's']) AS k);

SELECT 'eviction of short and long keys';
SELECT arraySort(arrayMap(x -> (length(x), substring(x, 1, 3)), topKWeighted(2)(k, w)))
FROM (SELECT repeat(toString(number), number % 40 + 1) AS k, if(number >= 998, 1000000, 1) AS w FROM numbers(1000));

SELECT 'merge of states';
SELECT arraySort(arrayMap(x -> (length(x), substring(x, 1, 1)), topKMerge(10)(s)))
FROM (SELECT number % 4 AS p, topKState(10)(repeat(char(97 + number % 6), 10 + 30 * (number % 6))) AS s FROM numbers(1000) GROUP BY p);

SELECT 'serialization of a state';
SELECT arraySort(arrayMap(x -> (length(x), substring(x, 1, 1)), finalizeAggregation(CAST(unhex(hex(s)), 'AggregateFunction(topK(10), String)'))))
FROM (SELECT topKState(10)(repeat(char(97 + number % 6), 10 + 30 * (number % 6))) AS s FROM numbers(1000));
