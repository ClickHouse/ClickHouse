-- Tags: no-random-settings
-- A sort by a constant key is a no-op and passes its chunks on; the next sort must not find the previous
-- sort's row count info on them (it used to fail with "ChunkInfoSortInputRows is inserted twice").
SELECT count()
FROM
(
    SELECT number
    FROM
    (
        SELECT number
        FROM numbers(10)
        ORDER BY toUInt8(1)
        LIMIT 5
    )
    ORDER BY number DESC
    LIMIT 2
);

SELECT count()
FROM
(
    SELECT number
    FROM
    (
        SELECT number
        FROM numbers(10)
        ORDER BY toUInt8(1)
        LIMIT 5
    )
    ORDER BY toUInt8(2)
    LIMIT 4
);

SELECT count()
FROM
(
    SELECT number
    FROM
    (
        SELECT number
        FROM numbers(100000)
        ORDER BY toUInt8(1)
        LIMIT 3
    )
    ORDER BY number DESC
    LIMIT 2
);
