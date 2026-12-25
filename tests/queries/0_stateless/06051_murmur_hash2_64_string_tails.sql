-- String values of every tail length, up to nine blocks; each value is followed by the next one, the last by the column padding.
SELECT length(s), murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring(repeat('Jackdaws love my big sphinx of quartz; 0123456789 abcdefghij', 2), 1 + number % 3, number) AS s FROM numbers(80))
ORDER BY number;

-- FixedString(N), two rows each.
SELECT 1, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 1), 1) AS s FROM numbers(2));
SELECT 2, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 2), 2) AS s FROM numbers(2));
SELECT 3, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 3), 3) AS s FROM numbers(2));
SELECT 4, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 4), 4) AS s FROM numbers(2));
SELECT 5, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 5), 5) AS s FROM numbers(2));
SELECT 6, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 6), 6) AS s FROM numbers(2));
SELECT 7, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 7), 7) AS s FROM numbers(2));
SELECT 8, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 8), 8) AS s FROM numbers(2));
SELECT 9, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 9), 9) AS s FROM numbers(2));
SELECT 10, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 10), 10) AS s FROM numbers(2));
SELECT 13, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 13), 13) AS s FROM numbers(2));
SELECT 15, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 15), 15) AS s FROM numbers(2));
SELECT 16, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 16), 16) AS s FROM numbers(2));
SELECT 17, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 17), 17) AS s FROM numbers(2));
SELECT 32, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 32), 32) AS s FROM numbers(2));
SELECT 33, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 33), 33) AS s FROM numbers(2));
SELECT 64, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 64), 64) AS s FROM numbers(2));
SELECT 65, murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT toFixedString(substring(repeat('Pack my box with five dozen liquor jugs, 9876543210 zyxwvuts', 2), 1 + number, 65), 65) AS s FROM numbers(2));

-- Strings nested in other types.
SELECT 'Array', murmurHash2_64(materialize(['', 'a', 'abcdefghijk'])), gccMurmurHash(materialize(['', 'a', 'abcdefghijk']));
SELECT 'Tuple', murmurHash2_64(materialize(('abcde', toFixedString('xyz', 3)))), gccMurmurHash(materialize(('abcde', toFixedString('xyz', 3))));
SELECT 'Map', murmurHash2_64(materialize(map('k1', 'v-one', 'key2', 'v2'))), gccMurmurHash(materialize(map('k1', 'v-one', 'key2', 'v2')));
SELECT 'Nullable', murmurHash2_64(s), gccMurmurHash(s) FROM (SELECT arrayJoin([NULL, 'abcdefghij']::Array(Nullable(String))) AS s);
SELECT 'LowCardinality', murmurHash2_64(toLowCardinality(materialize('abcdefghijklm'))), gccMurmurHash(toLowCardinality(materialize('abcdefghijklm')));

-- A constant argument of a multi-argument call is hashed by the same function over the plain value: both must agree.
WITH 'abc' AS s SELECT length(s), min(murmurHash2_64(number, s) = murmurHash2_64(number, materialize(s))), min(gccMurmurHash(number, s) = gccMurmurHash(number, materialize(s))) FROM numbers(3);
WITH 'abcdefg' AS s SELECT length(s), min(murmurHash2_64(number, s) = murmurHash2_64(number, materialize(s))), min(gccMurmurHash(number, s) = gccMurmurHash(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghi' AS s SELECT length(s), min(murmurHash2_64(number, s) = murmurHash2_64(number, materialize(s))), min(gccMurmurHash(number, s) = gccMurmurHash(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghijklmno' AS s SELECT length(s), min(murmurHash2_64(number, s) = murmurHash2_64(number, materialize(s))), min(gccMurmurHash(number, s) = gccMurmurHash(number, materialize(s))) FROM numbers(3);
WITH 'abcdefghijklmnopq' AS s SELECT length(s), min(murmurHash2_64(number, s) = murmurHash2_64(number, materialize(s))), min(gccMurmurHash(number, s) = gccMurmurHash(number, materialize(s))) FROM numbers(3);
