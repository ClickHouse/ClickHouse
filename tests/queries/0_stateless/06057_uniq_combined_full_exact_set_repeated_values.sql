-- `uniqCombined` keeps an exact set of the hashes of `String` values until it holds 4096 of them (at the
-- default precision), and turns it into HLL only on a new value, so the repeated values after the set fills
-- keep the count exact. An aggregation without keys inserts the values in batches, a `GROUP BY` whose keys
-- alternate inserts them one by one, and `-Merge` inserts the values of each state into the merged one.
SET max_threads = 1;

SELECT uniqCombined(s), uniqCombined64(s) FROM (SELECT toString(number % 4096) AS s FROM numbers(12288));

SELECT k, uniqCombined(s), uniqCombined64(s)
FROM (SELECT number % 2 AS k, toString(intDiv(number, 2) % 4096) AS s FROM numbers(16384))
GROUP BY k
ORDER BY k;

SELECT uniqCombinedMerge(state) FROM
(
    SELECT uniqCombinedState(toString(number)) AS state FROM numbers(4096)
    UNION ALL
    SELECT uniqCombinedState(toString(number)) FROM numbers(4096)
);
