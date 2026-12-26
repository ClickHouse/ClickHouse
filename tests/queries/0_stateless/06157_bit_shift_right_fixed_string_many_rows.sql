-- The FixedString branch of bitShiftRight must produce the same bytes for every row of a large block:
-- n bytes, the first `shift / 8` of them zero, the rest equal to the String branch (which drops those bytes).

SELECT count(), countIf(
    hex(bitShiftRight(toFixedString(s, 16), shift))
        = concat(repeat('00', intDiv(shift, 8)), hex(bitShiftRight(s, shift))))
FROM
(
    SELECT
        substring(concat(toString(cityHash64(number)), toString(cityHash64(number + 1))), 1, 16) AS s,
        number % 128 AS shift
    FROM numbers(100000)
)
SETTINGS max_block_size = 100000;

-- The same with a constant shift amount.
SELECT count(), countIf(
    hex(bitShiftRight(toFixedString(s, 16), 20)) = concat('0000', hex(bitShiftRight(s, 20))))
FROM
(
    SELECT substring(concat(toString(cityHash64(number)), toString(cityHash64(number + 1))), 1, 16) AS s
    FROM numbers(100000)
)
SETTINGS max_block_size = 100000;
