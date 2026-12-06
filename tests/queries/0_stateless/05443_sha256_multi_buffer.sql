-- Test SIMD / SHA-NI / multi-buffer SHA-256 implementation for correctness.
-- Must also run in FIPS builds (no no-openssl-fips): FIPS mode dispatches to OpenSSL EVP_sha256.

-- FIPS 180-4 test vectors
SELECT hex(SHA256(''));
SELECT hex(SHA256('abc'));
SELECT hex(SHA256('abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq'));
SELECT hex(SHA256('abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu'));

-- Boundary sizes for SHA-256 padding (1 block vs 2 blocks threshold at 55/56 bytes)
SELECT hex(SHA256(repeat('x', 55)));
SELECT hex(SHA256(repeat('x', 56)));
SELECT hex(SHA256(repeat('x', 64)));
SELECT hex(SHA256(repeat('x', 128)));

-- Batch boundary tests across various row counts
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(1);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(2);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(3);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(7);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(8);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(9);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(15);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(16);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(17);
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(100);

-- FixedString input (single-block and multi-block)
SELECT hex(SHA256(toFixedString('hello', 5)));
SELECT hex(SHA256(toFixedString('abc', 10)));
SELECT hex(SHA256(toFixedString(repeat('x', 56), 64)));
SELECT hex(SHA256(toFixedString(repeat('y', 100), 100)));

-- Empty block (0 rows)
SELECT count() FROM (SELECT SHA256(toString(number)) FROM numbers(0));

-- Variable-length strings in the same batch (tests lane divergence in multi-buffer processing)
SELECT hex(SHA256(s)) FROM
(
    SELECT arrayJoin(['', 'a', repeat('b', 55), repeat('c', 56), repeat('d', 100), repeat('e', 200)]) AS s
)
ORDER BY length(s);

-- IPv6 input
SELECT hex(SHA256(toIPv6('::1')));

-- Long string (100000 bytes = 1562.5 blocks)
SELECT hex(SHA256(repeat('x', 100000)));

-- Single row
SELECT hex(SHA256('single'));

-- Large batch: many full batches plus partial trailing batch
SELECT sum(reinterpretAsUInt64(substring(SHA256(toString(number)), 1, 8))) FROM numbers(10000);
