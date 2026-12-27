-- `FixedString` compared with a constant takes one vector load per row for sizes up to 32.
-- The rows differ from the constants in the first or in the last byte, or not at all.
-- The comparison with a materialized constant uses another implementation and must agree.

DROP TABLE IF EXISTS t_fixed_string_constant;
CREATE TABLE t_fixed_string_constant
(
    s1 FixedString(1), s15 FixedString(15), s16 FixedString(16), s17 FixedString(17), s32 FixedString(32), s33 FixedString(33), s64 FixedString(64), s65 FixedString(65)
)
ENGINE = Memory;

INSERT INTO t_fixed_string_constant
WITH (n -> multiIf(number % 3 = 0, repeat('a', n), number % 3 = 1, repeat('a', n - 1) || 'b', 'b' || repeat('a', n - 1))) AS value
SELECT value(1), value(15), value(16), value(17), value(32), value(33), value(64), value(65) FROM numbers(100);

SELECT 'equal to the size';
SELECT countIf(s1 = 'a'), countIf(s15 = repeat('a', 15)), countIf(s16 = repeat('a', 16)), countIf(s17 = repeat('a', 17)), countIf(s32 = repeat('a', 32)),
    countIf(s33 = repeat('a', 33)), countIf(s64 = repeat('a', 64)), countIf(s65 = repeat('a', 65)) FROM t_fixed_string_constant;
SELECT countIf(s1 != 'a'), countIf(s15 != repeat('a', 15)), countIf(s16 != repeat('a', 16)), countIf(s17 != repeat('a', 17)), countIf(s32 != repeat('a', 32)),
    countIf(s33 != repeat('a', 33)), countIf(s64 != repeat('a', 64)), countIf(s65 != repeat('a', 65)) FROM t_fixed_string_constant;

SELECT 'longer constant: zero bytes, then a non-zero byte';
SELECT countIf(s1 = 'a\0\0'), countIf(s15 = repeat('a', 15) || '\0'), countIf(s17 = repeat('a', 17) || repeat('\0', 100)), countIf(s64 = repeat('a', 64) || '\0') FROM t_fixed_string_constant;
SELECT countIf(s1 = 'a\0b'), countIf(s15 = repeat('a', 15) || 'b'), countIf(s17 = repeat('a', 17) || repeat('\0', 100) || 'b'), countIf(s64 = repeat('a', 64) || 'b') FROM t_fixed_string_constant;
SELECT countIf(s1 != 'a\0b'), countIf(s15 != repeat('a', 15) || 'b') FROM t_fixed_string_constant;

SELECT 'shorter constant';
SELECT countIf(s15 = 'a'), countIf(s17 = repeat('a', 16)), countIf(s33 = ''), countIf(s64 = repeat('a', 63)) FROM t_fixed_string_constant;
SELECT countIf(s = 'abc'), countIf('abc' = s), countIf(s = 'abcd'), countIf(s != 'abc'), countIf(s = '')
FROM (SELECT toFixedString(['abc', 'abd', '', 'ab\0c'][number % 4 + 1], 20) AS s FROM numbers(100));

SELECT 'disagreements with a materialized constant';
SELECT countIf((s = 'abc') != (s = materialize('abc'))), countIf((s = 'abc\0\0') != (s = materialize('abc\0\0')))
FROM (SELECT toFixedString(substring('abc', 1, number % 4) || if(number % 5 = 0, '\0x', ''), 25) AS s FROM numbers(1000));

DROP TABLE t_fixed_string_constant;
