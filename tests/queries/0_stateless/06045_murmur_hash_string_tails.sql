-- String values of every tail length, two blocks and more; each value is followed by the next one, the last by the column padding.
SELECT length(s), murmurHash3_64(s), hex(murmurHash3_128(s))
FROM (SELECT number, substring('Jackdaws love my big sphinx of quartz; 0123456789 abcdefghij', 1 + number % 3, number) AS s FROM numbers(36))
ORDER BY number;

-- FixedString(N), two rows each.
SELECT 1, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 1), 1) AS s FROM numbers(2));
SELECT 2, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 2), 2) AS s FROM numbers(2));
SELECT 3, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 3), 3) AS s FROM numbers(2));
SELECT 4, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 4), 4) AS s FROM numbers(2));
SELECT 5, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 5), 5) AS s FROM numbers(2));
SELECT 7, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 7), 7) AS s FROM numbers(2));
SELECT 8, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 8), 8) AS s FROM numbers(2));
SELECT 9, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 9), 9) AS s FROM numbers(2));
SELECT 12, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 12), 12) AS s FROM numbers(2));
SELECT 15, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 15), 15) AS s FROM numbers(2));
SELECT 16, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 16), 16) AS s FROM numbers(2));
SELECT 17, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 17), 17) AS s FROM numbers(2));
SELECT 24, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 24), 24) AS s FROM numbers(2));
SELECT 31, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 31), 31) AS s FROM numbers(2));
SELECT 33, murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT toFixedString(substring('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 1 + number, 33), 33) AS s FROM numbers(2));

-- Strings nested in other types.
SELECT 'Array', murmurHash3_64(materialize(['', 'a', 'abcdefghijk'])), hex(murmurHash3_128(materialize(['', 'a', 'abcdefghijk'])));
SELECT 'Tuple', murmurHash3_64(materialize(('abcde', toFixedString('xyz', 3)))), hex(murmurHash3_128(materialize(('abcde', toFixedString('xyz', 3)))));
SELECT 'Map', murmurHash3_64(materialize(map('k1', 'v-one', 'key2', 'v2'))), hex(murmurHash3_128(materialize(map('k1', 'v-one', 'key2', 'v2'))));
SELECT 'Nullable', murmurHash3_64(s), hex(murmurHash3_128(s)) FROM (SELECT arrayJoin([NULL, 'abcdefghij']::Array(Nullable(String))) AS s);
SELECT 'LowCardinality', murmurHash3_64(toLowCardinality(materialize('abcdefghijklm'))), hex(murmurHash3_128(toLowCardinality(materialize('abcdefghijklm'))));

-- A constant argument of a multi-argument call is hashed by the same function over the plain value: both must agree.
WITH 'abc' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
WITH 'abcdefg' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
WITH 'abcdefgh' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghi' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghijklmno' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghijklmnopq' AS s SELECT length(s), min(murmurHash3_64(number, s) = murmurHash3_64(number, materialize(s))), min(murmurHash3_128(number, s) = murmurHash3_128(number, materialize(s))) FROM numbers(3);
