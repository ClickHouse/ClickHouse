-- Keys containing `JSON` use `SingleValueDataGenericWithColumn`.
-- The first block contains only a key with a `NULL` element.
SELECT min(k).1, argMin(number, k), sumArgMin(number, k)
FROM (SELECT number, (nullIf(number, 0), '{}'::JSON) AS k FROM numbers(3))
SETTINGS max_threads = 1, max_block_size = 1;

-- Merge a state with a `NaN` key and a state with finite keys.
SELECT minMerge(m).1, argMinMerge(a), sumArgMinMerge(s)
FROM
(
    SELECT minState(k) AS m, argMinState(number, k) AS a, sumArgMinState(number, k) AS s
    FROM (SELECT number, (if(number = 0, nan, -toFloat64(number)), '{}'::JSON) AS k FROM numbers(3))
    GROUP BY number = 0
);

-- The nullable value can also be inside the `JSON` object.
SELECT min([j])[1].a, min(map('k', j))['k'].a
FROM (SELECT if(number = 0, '{"a":null}', '{"a":42}')::JSON(a Nullable(UInt8)) AS j FROM numbers(2))
SETTINGS max_threads = 1, max_block_size = 1;
