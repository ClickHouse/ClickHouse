-- Tags: no-fasttest
-- BLAKE3 of many rows: lengths around the block (64 bytes) and chunk (1024 bytes) boundaries, rows longer than a chunk,
-- rows of different lengths in one block, incomplete groups of rows and all argument types.
-- The checksums include each row, so that a hash written to the wrong row is detected.

SELECT length(s), hex(BLAKE3(s)) FROM (SELECT arrayStringConcat(arrayMap(i -> char(i % 251), range(number))) AS s FROM numbers(1100))
WHERE length(s) IN (0, 1, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025) ORDER BY length(s);

SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT arrayStringConcat(arrayMap(i -> char(i % 251), range(number))) AS s FROM numbers(2100));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT arrayStringConcat(arrayMap(i -> char((number * 131 + i * 7) % 256), range(number % 201))) AS s FROM numbers(20000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT arrayStringConcat(arrayMap(i -> char((number * 17 + i * 13) % 256), range(cityHash64(number) % 1101))) AS s FROM numbers(3000)) SETTINGS max_block_size = 100;
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT if(number % 7 = 0, repeat('x', 1000 + number % 300), toString(number)) AS s FROM numbers(10000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT if(number % 16 = 15, repeat('x', 1000), toString(number)) AS s FROM numbers(10000));

SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toString(number) AS s FROM numbers(1000)) SETTINGS max_block_size = 1;
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toString(number) AS s FROM numbers(1000)) SETTINGS max_block_size = 15;
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toString(number) AS s FROM numbers(1000)) SETTINGS max_block_size = 17;

SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toFixedString(leftPad(toString(number), 64, 'b'), 64) AS s FROM numbers(1000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toFixedString(leftPad(toString(number), 65, 'c'), 65) AS s FROM numbers(1000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toFixedString(leftPad(toString(number), 1025, 'e'), 1025) AS s FROM numbers(100));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toIPv6(IPv4NumToString(toUInt32(number * 2654435761))) AS s FROM numbers(1000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT if(number % 3 = 0, NULL, toString(number)) AS s FROM numbers(1000));
SELECT count(), sum(cityHash64(s, BLAKE3(s))) FROM (SELECT toLowCardinality(toString(number % 100)) AS s FROM numbers(1000));
