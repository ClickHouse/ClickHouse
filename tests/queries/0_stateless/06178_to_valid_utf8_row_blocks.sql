-- Rows of `toValidUTF8` across its blocks of up to 4096 rows: runs of valid rows, invalid rows at the edges of the blocks,
-- and a block with many invalid rows, after which rows are converted one by one. Both block sizes must give the same
-- result.

SELECT count(), countIf(isValidUTF8(t)), countIf(t = s), sum(cityHash64(t))
FROM
(
    SELECT
        if(n % 4096 IN (0, 1, 4095) OR (intDiv(n, 4096) = 2 AND n % 3 = 0) OR n % 1000 = 7,
            concat('ab', char(0xFF), toString(n), char(0xE2, 0x82)), concat('ж', toString(n))) AS s,
        toValidUTF8(s) AS t
    FROM (SELECT number AS n FROM numbers(30000))
)
SETTINGS max_block_size = 65536;

SELECT count(), countIf(isValidUTF8(t)), countIf(t = s), sum(cityHash64(t))
FROM
(
    SELECT
        if(n % 4096 IN (0, 1, 4095) OR (intDiv(n, 4096) = 2 AND n % 3 = 0) OR n % 1000 = 7,
            concat('ab', char(0xFF), toString(n), char(0xE2, 0x82)), concat('ж', toString(n))) AS s,
        toValidUTF8(s) AS t
    FROM (SELECT number AS n FROM numbers(30000))
)
SETTINGS max_block_size = 1;
