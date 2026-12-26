-- Bytes above 0x7f must compare as unsigned, like String comparison, on every architecture.

SELECT compareSubstrings(unhex('80'), unhex('7F'), 0, 0, 1);
SELECT compareSubstrings(unhex('7F'), unhex('80'), 0, 0, 1);
SELECT compareSubstrings(materialize(unhex('C3A9')), 'a', 0, 0, 2);
SELECT compareSubstrings('a', materialize(unhex('C3A9')), 0, 0, 2);
SELECT compareSubstrings(materialize(unhex('FF')), materialize('a'), 0, 0, 1);
SELECT compareSubstrings(toFixedString(unhex('80'), 1), toFixedString(unhex('7F'), 1), 0, 0, 1);
SELECT compareSubstrings(materialize(toFixedString(unhex('80'), 1)), materialize(unhex('7F')), 0, 0, 1);
SELECT compareSubstrings(materialize(unhex('7F')), materialize(toFixedString(unhex('80'), 1)), 0, 0, 1);
SELECT compareSubstrings(materialize(toFixedString(unhex('80'), 1)), unhex('7F'), 0, 0, 1);
SELECT compareSubstrings(unhex('7F'), materialize(toFixedString(unhex('80'), 1)), 0, 0, 1);
SELECT compareSubstrings(s1, s2, 0, 0, 1) = (s1 > s2) - (s1 < s2)
FROM (SELECT unhex(hex(toUInt8(number))) AS s1, unhex(hex(toUInt8(255 - number))) AS s2 FROM numbers(256))
GROUP BY 1;
