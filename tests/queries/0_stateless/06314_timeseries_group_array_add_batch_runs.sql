-- `timeSeriesGroupArray(timestamp, value)` with `GROUP BY` adds the consecutive rows of a block that go to the same state at once.
-- Each case compares the result with the same samples gathered with `groupArray` and sorted by timestamp.

SELECT 'runs of rows of one group';
SELECT count(), countIf(s != r), sum(length(s))
FROM
(
    SELECT run, id, timeSeriesGroupArray(t, v) AS s, arraySort(x -> x.1, groupArray((t, v))) AS r
    FROM
    (
        SELECT run, intDiv(number, run) AS id, toDateTime64(1700000000 + number * 15, 3, 'UTC') AS t, toFloat64(number) / 8 AS v
        FROM
        (
            SELECT 2 AS run, number FROM numbers(30000)
            UNION ALL SELECT 31, number FROM numbers(30000)
            UNION ALL SELECT 300, number FROM numbers(30000)
            UNION ALL SELECT 5000, number FROM numbers(30000)
        )
    )
    GROUP BY run, id
);

-- One sample per timestamp is kept, the greatest value (all values are finite), so the reference keeps the last of the sorted pairs.
SELECT 'runs with equal and descending timestamps';
SELECT count(), countIf(s != r), sum(length(s))
FROM
(
    SELECT
        id,
        timeSeriesGroupArray(t, v) AS s,
        arraySort(groupArray((t, v))) AS sorted,
        arrayFilter((x, i) -> i = length(sorted) OR sorted[i + 1].1 != x.1, sorted, arrayEnumerate(sorted)) AS r
    FROM
    (
        SELECT intDiv(number, 100) AS id, toDateTime64(1700000000 + ((99 - number % 100) % 37) * 15, 3, 'UTC') AS t, toFloat64(number) / 8 AS v
        FROM numbers(30000)
    )
    GROUP BY id
);

SELECT '-If in runs';
SELECT count(), countIf(s != r), sum(length(s))
FROM
(
    SELECT id, timeSeriesGroupArrayIf(t, v, toUInt8(number % 3)) AS s, arraySort(x -> x.1, groupArrayIf((t, v), number % 3 != 0)) AS r
    FROM
    (
        SELECT number, intDiv(number, 300) AS id, toDateTime64(1700000000 + number * 15, 3, 'UTC') AS t, toFloat64(number) / 8 AS v
        FROM numbers(30000)
    )
    GROUP BY id
);

SELECT 'Nullable value in runs';
SELECT count(), countIf(s != r), sum(length(s))
FROM
(
    SELECT id, timeSeriesGroupArray(t, v) AS s, arraySort(x -> x.1, groupArrayIf((t, assumeNotNull(v)), v IS NOT NULL)) AS r
    FROM
    (
        SELECT intDiv(number, 300) AS id, toDateTime64(1700000000 + number * 15, 3, 'UTC') AS t, if(number % 7 = 0, NULL, toFloat64(number) / 8) AS v
        FROM numbers(30000)
    )
    GROUP BY id
);

SELECT 'runs split across blocks';
SELECT count(), countIf(s != r), sum(length(s))
FROM
(
    SELECT id, timeSeriesGroupArray(t, v) AS s, arraySort(x -> x.1, groupArray((t, v))) AS r
    FROM
    (
        SELECT intDiv(number, 1500) AS id, toDateTime64(1700000000 + number * 15, 3, 'UTC') AS t, toFloat64(number) / 8 AS v
        FROM numbers(30000)
    )
    GROUP BY id
    SETTINGS max_block_size = 1000
);

-- The limit is checked after each block, so the later blocks have rows of kept groups and rows without a state.
-- How many groups are kept depends on the threads, so only the results are checked.
SELECT 'null places';
SELECT count() > 0, countIf(s != r)
FROM
(
    SELECT id, timeSeriesGroupArray(t, v) AS s, arraySort(x -> x.1, groupArray((t, v))) AS r
    FROM
    (
        SELECT intDiv(number, 300) AS id, toDateTime64(1700000000 + number * 15, 3, 'UTC') AS t, toFloat64(number) / 8 AS v
        FROM numbers(30000)
    )
    GROUP BY id
    SETTINGS max_rows_to_group_by = 10, group_by_overflow_mode = 'any', max_block_size = 1000
);
