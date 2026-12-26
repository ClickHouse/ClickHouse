-- `LIMIT ... WITH TIES` whose ties continue past the limit into later merged blocks.
SET max_threads = 1, max_block_size = 4;

SELECT count(), sum(x), min(x), max(x)
FROM
(
    SELECT x
    FROM (SELECT intDiv(number, 10) AS x FROM numbers(100) ORDER BY rand())
    ORDER BY x
    LIMIT 3 WITH TIES
);

SELECT groupArray(x)
FROM
(
    SELECT x
    FROM (SELECT intDiv(number, 7) AS x FROM numbers_mt(1000) ORDER BY rand())
    ORDER BY x
    LIMIT 9 WITH TIES
);
