-- Materializing a constant String writes one value many times (ColumnString::replicate).
-- Each query checks every row against the constant itself, and the total length.
-- The values end with 'x', so a copy shifted by some bytes does not compare equal.

-- 15 copies of 64 bytes per block, 960 bytes.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 63) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 63) || 'x') AS s FROM numbers(1000)) SETTINGS max_block_size = 15;

-- 16 copies of 64 bytes, 1024 bytes.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 63) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 63) || 'x') AS s FROM numbers(1000)) SETTINGS max_block_size = 16;

-- 16 copies of 63 bytes, 1008 bytes.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 62) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 62) || 'x') AS s FROM numbers(1000)) SETTINGS max_block_size = 16;

-- 1023 and 1024 copies of 1 byte.
SELECT count(), countIf(s != 'x'), sum(length(s))
FROM (SELECT materialize('x') AS s FROM numbers(5000)) SETTINGS max_block_size = 1023;
SELECT count(), countIf(s != 'x'), sum(length(s))
FROM (SELECT materialize('x') AS s FROM numbers(5000)) SETTINGS max_block_size = 1024;

-- Many copies of a short string, much more than 16 KiB per block.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 10) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 10) || 'x') AS s FROM numbers(200000)) SETTINGS max_block_size = 65409;

-- Strings of 16 KiB, of 16 KiB + 1 byte, and longer.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 16383) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 16383) || 'x') AS s FROM numbers(100)) SETTINGS max_block_size = 17;
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 16384) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 16384) || 'x') AS s FROM numbers(100)) SETTINGS max_block_size = 17;
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 39999) || 'x'), sum(length(s))
FROM (SELECT materialize(left(repeat('0123456789', 4000), 39999) || 'x') AS s FROM numbers(60)) SETTINGS max_block_size = 20;

-- Empty strings.
SELECT count(), countIf(s != ''), sum(length(s))
FROM (SELECT materialize('') AS s FROM numbers(1000));

-- Nullable and Tuple constants.
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 99) || 'x'), sum(length(s))
FROM (SELECT materialize(toNullable(left(repeat('0123456789', 4000), 99) || 'x')) AS s FROM numbers(1000)) SETTINGS max_block_size = 64;
SELECT count(), countIf(s != left(repeat('0123456789', 4000), 99) || 'x'), sum(length(s))
FROM (SELECT materialize(tuple(left(repeat('0123456789', 4000), 99) || 'x', 1)).1 AS s FROM numbers(1000)) SETTINGS max_block_size = 64;

-- ARRAY JOIN without lazy replication: a different number of copies of a different string per row.
-- The strings are read from a table, and the LIMIT keeps the checks after the ARRAY JOIN, so that it copies `s`.
DROP TABLE IF EXISTS t_replicate_strings;
CREATE TABLE t_replicate_strings (n UInt64, s String) ENGINE = Memory;
INSERT INTO t_replicate_strings SELECT number, leftPad(toString(number), 1 + number % 100, 'x') FROM numbers(5000);
SELECT count(), countIf(s != leftPad(toString(n), 1 + n % 100, 'x')), sum(length(s))
FROM (SELECT n, s FROM t_replicate_strings ARRAY JOIN range(n % 121) AS x LIMIT 1000000000)
SETTINGS enable_lazy_columns_replication = 0;
TRUNCATE TABLE t_replicate_strings;
INSERT INTO t_replicate_strings SELECT number, leftPad(toString(number), 1 + (number * 7919) % 20000, 'x') FROM numbers(100);
SELECT count(), countIf(s != leftPad(toString(n), 1 + (n * 7919) % 20000, 'x')), sum(length(s))
FROM (SELECT n, s FROM t_replicate_strings ARRAY JOIN range(n % 41) AS x LIMIT 1000000000)
SETTINGS enable_lazy_columns_replication = 0;
DROP TABLE t_replicate_strings;
