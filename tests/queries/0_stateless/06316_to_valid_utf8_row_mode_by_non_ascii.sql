-- After a block in which 1/7 to 1/4 of the rows are invalid, `toValidUTF8` converts the next rows one by one only if a
-- sample of them has few non-ASCII bytes and invalid rows. Both choices must give the same result as blocks of fewer
-- than 4096 rows, which never take that sample.

SELECT count(), countIf(isValidUTF8(t)), countIf(t = s), sum(cityHash64(t))
FROM
(
    SELECT
        concat(if(n < 40000, 'ж', repeat('ж', 9)), toString(n),
            if(n >= 256 AND n < 16640, '',
                multiIf(cityHash64(n) % 10 < 1, char(0xFF), cityHash64(n) % 10 < 2, char(0xE2, 0x82), ''))) AS s,
        toValidUTF8(s) AS t
    FROM (SELECT number AS n FROM numbers(60000))
)
SETTINGS max_block_size = 65536;

SELECT count(), countIf(isValidUTF8(t)), countIf(t = s), sum(cityHash64(t))
FROM
(
    SELECT
        concat(if(n < 40000, 'ж', repeat('ж', 9)), toString(n),
            if(n >= 256 AND n < 16640, '',
                multiIf(cityHash64(n) % 10 < 1, char(0xFF), cityHash64(n) % 10 < 2, char(0xE2, 0x82), ''))) AS s,
        toValidUTF8(s) AS t
    FROM (SELECT number AS n FROM numbers(60000))
)
SETTINGS max_block_size = 4095;
