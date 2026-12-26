-- `SHA224` on the padding boundaries, on batches of rows with different lengths and on every argument type.
-- Runs in FIPS builds too, where it hashes through the FIPS provider.

-- FIPS 180-4 test vectors
SELECT hex(SHA224(''));
SELECT hex(SHA224('abc'));
SELECT hex(SHA224('abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq'));

-- Padding boundaries: one block up to 55 bytes, two blocks from 56
SELECT length(s), hex(SHA224(s)) FROM (SELECT repeat('x', arrayJoin([55, 56, 63, 64, 65, 119, 120, 128])) AS s) ORDER BY length(s);

-- Full and partial batches of eight rows
SELECT sum(reinterpretAsUInt64(substring(SHA224(toString(number)), 1, 8))) FROM numbers(1);
SELECT sum(reinterpretAsUInt64(substring(SHA224(toString(number)), 1, 8))) FROM numbers(7);
SELECT sum(reinterpretAsUInt64(substring(SHA224(toString(number)), 1, 8))) FROM numbers(8);
SELECT sum(reinterpretAsUInt64(substring(SHA224(toString(number)), 1, 8))) FROM numbers(9);
SELECT sum(reinterpretAsUInt64(substring(SHA224(toString(number)), 1, 8))) FROM numbers(10000);

-- Rows with different numbers of blocks in one batch
SELECT groupArray(hex(SHA224(s))) FROM (SELECT if(number < 4, 'short', repeat('z', 64 + number)) AS s FROM numbers(8));
SELECT groupArray(hex(SHA224(s))) FROM (SELECT repeat('z', number * 37) AS s FROM numbers(11));

-- FixedString and IPv6
SELECT hex(SHA224(toFixedString('abc', 10)));
SELECT hex(SHA224(toFixedString(repeat('y', 100), 100)));
SELECT hex(SHA224(toIPv6('::1')));

-- Long string
SELECT hex(SHA224(repeat('x', 100000)));

SELECT toTypeName(SHA224('a'));
