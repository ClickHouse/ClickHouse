-- `wyHash64` of strings longer than 16 bytes, which go through the 16-byte and the 48-byte loops of the hash.
-- The expected values are computed by the original `wyhash` (final version 3), so the results must not change.

SELECT l, wyHash64(substring(repeat('0123456789abcdef', 64), 1, l))
FROM (SELECT arrayJoin([17, 31, 32, 33, 47, 48, 49, 64, 95, 96, 97, 145, 200, 1000]) AS l)
ORDER BY l;
