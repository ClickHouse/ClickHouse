SET max_threads = 1;

-- The second state adds key 63 before it increases the weight of key 0.
-- Eviction during the merge would lose the first contribution to key 0.
SELECT topKWeightedMerge(5)(s)
FROM
(
    SELECT number >= 63 AS part,
           topKWeightedState(5)(number % 64, if(number = 64, 119, 2 * (number + 1))) AS s
    FROM numbers(65)
    GROUP BY part
    ORDER BY part
);

-- Keys with the same tag differ in the middle. Empty keys and trailing zero bytes must also stay distinct.
SELECT arraySort(arrayMap(x -> (hex(x.1), x.2, x.3), topK(10, 3, 'counts')(k)))
FROM (SELECT arrayJoin(['', 'x', 'x\0', 'x\0\0', 'abcd1efgh', 'abcd2efgh', 'abcd1efgh', '']) AS k);

-- The reference hashes come from `0a56fca78`. Check the bytes at each storage transition and after a round trip.
SELECT n, cityHash64(hex(state)), hex(state) = hex(CAST(unhex(hex(state)), 'AggregateFunction(topK(100), String)'))
FROM
(
    SELECT n, topKState(100)(concat('part', toString(number % n))) AS state
    FROM numbers(300)
    ARRAY JOIN [1, 4, 5, 8, 9, 32, 63, 64, 65, 100] AS n
    GROUP BY n
)
ORDER BY n;

-- Read a state from `0a56fca78` with a nonzero error and alpha map. Key 0 returned after eviction.
WITH
    '020130A827200236334000109E02C20120BF015428FB015BE70195013C535E346211' AS bytes,
    CAST(unhex(bytes), 'AggregateFunction(topKWeighted(2, 1, \'counts\'), String, UInt64)') AS state
SELECT hex(state) = bytes, finalizeAggregation(state);

-- Keep a large key through several evictions and a state round trip.
SELECT arrayMap(k -> length(k), finalizeAggregation(CAST(unhex(hex(state)), 'AggregateFunction(topKWeighted(2), String, UInt64)')))
FROM
(
    SELECT topKWeightedState(2)(if(number = 0, repeat('a', 70000), toString(number)),
                                toUInt64(multiIf(number = 0, 100000, number = 1, 50000, 1))) AS state
    FROM numbers(1000)
);

-- A repeated key near the end of a batch must not recover weight from before an eviction.
SELECT topKWeighted(1, 1)(k, w), topKWeighted(1, 1)(toString(k), w)
FROM
(
    SELECT if(number = 190, 127, number) AS k, multiIf(number = 0, 10, k = 127, 6, 1) AS w
    FROM numbers(191)
);

-- A long batch has enough rows to build the index before the first eviction.
-- Check the filter and null map together, including the first accepted row.
SELECT topKWeightedIf(3, 3, 'counts')(k, w, keep),
       topKWeightedIf(3, 3, 'counts')(toString(k), w, keep)
FROM
(
    SELECT if(number % 7 = 0, NULL, number % 11) AS k, toInt32(k + 1) AS w, number % 3 != 0 AS keep
    FROM numbers(4096)
);

-- Key 1 occurs on both sides of the first eviction. Combining its weights across that boundary would change the winner.
SELECT topKWeighted(1, 1)(toUInt8(k), w), topKWeighted(1, 1)(toInt8(-k), w)
FROM
(
    SELECT if(number >= 64, 1, number) AS k, multiIf(number = 0, 10, number IN (1, 64), 6, 0) AS w
    FROM numbers(257)
);

-- Only accepted rows contribute to each byte key. Keep zero-weight keys in the state.
SELECT topKWeightedIf(6, 1, 'counts')(toUInt8(k), k - 1, k != 0)
FROM (SELECT number % 7 AS k FROM numbers(4095));

-- A short `FixedString` key must match even when the next row contains different bytes.
SELECT arrayMap(x -> (hex(x.1), x.2, x.3), topK(1, 3, 'counts')(k))
FROM (SELECT toFixedString(if(number % 2 = 0, 'x', toString(number % 31)), 4) AS k FROM numbers(4097));

-- Keep the hot key through evictions and across block boundaries. The array can have an empty view.
SELECT hex(topKWeighted(1)(toFixedString(toString(k), 4), toInt8(w))[1]),
       topKWeighted(1)(if(k = 0, [], [k, 7]), toInt16(w)),
       topKWeighted(1)((k, 'a'), w)
FROM
(
    SELECT if(number % 3 = 0, 0, number % 1000) AS k, if(k = 0, 100, 1) AS w
    FROM numbers(12000)
)
SETTINGS max_block_size = 2048;
