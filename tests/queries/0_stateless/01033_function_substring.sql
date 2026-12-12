SELECT '-- argument validation';

SELECT substring('hello', []); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT substring('hello', 1, []); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT substring(materialize('hello'), -1, -1);
SELECT substring(materialize('hello'), 0); -- { serverError ZERO_ARRAY_OR_TUPLE_INDEX }

SELECT '-- FixedString arguments';

SELECT substring(toFixedString('hello', 16), 1, 8);
SELECT substring(toFixedString(materialize('hello'), 16), 1, 8);
SELECT substring(toFixedString(toString(number), 16), 1, 8) FROM system.numbers LIMIT 10;
SELECT substring(toFixedString(toString(number), 4), 1, 3) FROM system.numbers LIMIT 995, 10;
SELECT substring(toFixedString(toString(number), 4), 1, number % 5) FROM system.numbers LIMIT 995, 10;
SELECT substring(toFixedString(toString(number), 4), 1 + number % 5) FROM system.numbers LIMIT 995, 10;
SELECT substring(toFixedString(toString(number), 4), 1 + number % 5, 1 + number % 3) FROM system.numbers LIMIT 995, 10;

SELECT '-- Enum arguments';

DROP TABLE IF EXISTS tab;
CREATE TABLE tab(e8 Enum8('hello' = -5, 'world' = 15), e16 Enum16('shark' = -999, 'eagle' = 9999)) ENGINE MergeTree ORDER BY tuple();
INSERT INTO TABLE tab VALUES ('hello', 'shark'), ('world', 'eagle');

-- positive offsets (slice from left)
SELECT substring(e8, 1), substring (e16, 1) FROM tab;
SELECT substring(e8, 2, 10), substring (e16, 2, 10) FROM tab;
-- negative offsets (slice from right)
SELECT substring(e8, -1), substring (e16, -1) FROM tab;
SELECT substring(e8, -2, 10), substring (e16, -2, 10) FROM tab;
-- zero offset/length
SELECT substring(e8, 1, 0), substring (e16, 1, 0) FROM tab;

SELECT '-- Constant enums';
SELECT substring(CAST('foo', 'Enum8(\'foo\' = 1)'), 1, 1), substring(CAST('foo', 'Enum16(\'foo\' = 1111)'), 1, 2);

DROP TABLE tab;

SELECT '-- negative offset argument';

SELECT substring('abc', number - 5) FROM system.numbers LIMIT 10;
SELECT substring(materialize('abc'), number - 5) FROM system.numbers LIMIT 10;
SELECT substring(toFixedString('abc', 3), number - 5) FROM system.numbers LIMIT 10;
SELECT substring(materialize(toFixedString('abc', 3)), number - 5) FROM system.numbers LIMIT 10;

SELECT substring('clickhouse', 2, -2);
SELECT substring(materialize('clickhouse'), 2, -2);
SELECT substring('clickhouse', materialize(2), -2);
SELECT substring(materialize('clickhouse'), materialize(2), -2);
SELECT substring('clickhouse', 2, materialize(-2));
SELECT substring(materialize('clickhouse'), 2, materialize(-2));
SELECT substring('clickhouse', materialize(2), materialize(-2));
SELECT substring(materialize('clickhouse'), materialize(2), materialize(-2));

SELECT '-- negative length argument';

SELECT substring('abcdefgh', 2, -2);
SELECT substring('abcdefgh', materialize(2), -2);
SELECT substring('abcdefgh', 2, materialize(-2));
SELECT substring('abcdefgh', materialize(2), materialize(-2));

SELECT substring(cast('abcdefgh' AS FixedString(8)), 2, -2);
SELECT substring(cast('abcdefgh' AS FixedString(8)), materialize(2), -2);
SELECT substring(cast('abcdefgh' AS FixedString(8)), 2, materialize(-2));
SELECT substring(cast('abcdefgh' AS FixedString(8)), materialize(2), materialize(-2));

DROP TABLE IF EXISTS tab;
CREATE TABLE tab (s String, l Int8, r Int8) ENGINE = Memory;
INSERT INTO tab VALUES ('abcdefgh', 2, -2), ('12345678', 3, -3);

SELECT substring(s, 2, -2) FROM tab;
SELECT substring(s, l, -2) FROM tab;
SELECT substring(s, 2, r) FROM tab;
SELECT substring(s, l, r) FROM tab;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab (s FixedString(8), l Int8, r Int8) ENGINE = Memory;
INSERT INTO tab VALUES ('abcdefgh', 2, -2), ('12345678', 3, -3);

SELECT substring(s, 2, -2) FROM tab;
SELECT substring(s, l, -2) FROM tab;
SELECT substring(s, 2, r) FROM tab;
SELECT substring(s, l, r) FROM tab;

DROP TABLE IF EXISTS tab;

SELECT '-- negative offset and size';

SELECT substring('abcdefgh', -2, -2);
SELECT substring(materialize('abcdefgh'), -2, -2);
SELECT substring(materialize('abcdefgh'), materialize(-2), materialize(-2));

SELECT substring('abcdefgh', -2, -1);
SELECT substring(materialize('abcdefgh'), -2, -1);
SELECT substring(materialize('abcdefgh'), materialize(-2), materialize(-1));

SELECT substring(cast('abcdefgh' AS FixedString(8)), -2, -2);
SELECT substring(materialize(cast('abcdefgh' AS FixedString(8))), -2, -2);
SELECT substring(materialize(cast('abcdefgh' AS FixedString(8))), materialize(-2), materialize(-2));

SELECT substring(cast('abcdefgh' AS FixedString(8)), -2, -1);
SELECT substring(materialize(cast('abcdefgh' AS FixedString(8))), -2, -1);
SELECT substring(materialize(cast('abcdefgh' AS FixedString(8))), materialize(-2), materialize(-1));

DROP TABLE IF EXISTS t;
CREATE TABLE t
(
    s String,
    l Int8,
    r Int8
) ENGINE = Memory;

INSERT INTO t VALUES ('abcdefgh', -2, -2),('12345678', -3, -3);

SELECT substring(s, -2, -2) FROM t;
SELECT substring(s, l, -2) FROM t;
SELECT substring(s, -2, r) FROM t;
SELECT substring(s, l, r) FROM t;

SELECT '-';
DROP TABLE IF EXISTS t;
CREATE TABLE t(
                  s FixedString(8),
                  l Int8,
                  r Int8
) engine = Memory;
INSERT INTO t VALUES ('abcdefgh', -2, -2),('12345678', -3, -3);

SELECT substring(s, -2, -2) FROM t;
SELECT substring(s, l, -2) FROM t;
SELECT substring(s, -2, r) FROM t;
SELECT substring(s, l, r) FROM t;

DROP table if exists t;

SELECT '-- oversized negative offset in substringUTF8';

SELECT substringUTF8(materialize('café au lait'), -15, 5);
SELECT substringUTF8(materialize('café au lait'), -15, 3);
SELECT substringUTF8(materialize('Éclair is fresh'), -16, 5);

SELECT '-- UBSAN bug';

SELECT substringUTF8('hello, Ð¿Ñ�Ð¸Ð²ÐµÑ�', -9223372036854775808, number) FROM numbers(16) FORMAT Null;

SELECT '-- Alias';
SELECT byteSlice('hello', 2, 2);

SELECT '-- constant arguments give the same slices as non-constant ones';

-- empty rows, truncated sequences at the row end, never-lead bytes, lone continuation bytes between ASCII runs
CREATE VIEW slices_mixed AS SELECT number, multiIf(number % 29 = 0, '', number % 29 = 1, unhex('61E4B8'), number % 29 = 2, unhex('F8FFFE80BF'), number % 29 = 3, unhex('F09F98'), number % 29 = 4, concat(repeat('x', number % 23), unhex('80'), repeat('y', number % 13)), concat(repeat('a', number % 19), reinterpretAsString(cityHash64(number)), repeat('é世𝄞', number % 3), repeat('b', number % 11))) AS s FROM numbers(30000);
CREATE VIEW slices_ascii AS SELECT number, if(number % 29 = 0, '', concat(repeat('a', number % 19), hex(cityHash64(number)), repeat('b', number % 11))) AS s FROM numbers(30000);

SELECT countIf(substring(s, 1, 1) != substring(s, materialize(1), materialize(1)) OR substring(s, 1, 8) != substring(s, materialize(1), materialize(8)) OR substring(s, 1, 9) != substring(s, materialize(1), materialize(9)) OR substring(s, 2, 5) != substring(s, materialize(2), materialize(5)) OR substring(s, 8, 8) != substring(s, materialize(8), materialize(8)) OR substring(s, 9, 17) != substring(s, materialize(9), materialize(17)) OR substring(s, 17, 9) != substring(s, materialize(17), materialize(9)) OR substring(s, 2, 4611686018427387904) != substring(s, materialize(2), materialize(4611686018427387904)) OR substring(s, 4611686018427387904, 5) != substring(s, materialize(4611686018427387904), materialize(5))), sum(cityHash64(substring(s, 1, 1), substring(s, 1, 8), substring(s, 1, 9), substring(s, 2, 5), substring(s, 8, 8), substring(s, 9, 17), substring(s, 17, 9), substring(s, 2, 4611686018427387904), substring(s, 4611686018427387904, 5))) FROM slices_mixed;
SELECT countIf(substringUTF8(s, 1, 1) != substringUTF8(s, materialize(1), materialize(1)) OR substringUTF8(s, 1, 8) != substringUTF8(s, materialize(1), materialize(8)) OR substringUTF8(s, 1, 9) != substringUTF8(s, materialize(1), materialize(9)) OR substringUTF8(s, 2, 5) != substringUTF8(s, materialize(2), materialize(5)) OR substringUTF8(s, 8, 8) != substringUTF8(s, materialize(8), materialize(8)) OR substringUTF8(s, 9, 17) != substringUTF8(s, materialize(9), materialize(17)) OR substringUTF8(s, 17, 9) != substringUTF8(s, materialize(17), materialize(9)) OR substringUTF8(s, 2, 4611686018427387904) != substringUTF8(s, materialize(2), materialize(4611686018427387904)) OR substringUTF8(s, 4611686018427387904, 5) != substringUTF8(s, materialize(4611686018427387904), materialize(5))), sum(cityHash64(substringUTF8(s, 1, 1), substringUTF8(s, 1, 8), substringUTF8(s, 1, 9), substringUTF8(s, 2, 5), substringUTF8(s, 8, 8), substringUTF8(s, 9, 17), substringUTF8(s, 17, 9), substringUTF8(s, 2, 4611686018427387904), substringUTF8(s, 4611686018427387904, 5))) FROM slices_mixed;
SELECT countIf(substringUTF8(s, 1, 1) != substringUTF8(s, materialize(1), materialize(1)) OR substringUTF8(s, 1, 8) != substringUTF8(s, materialize(1), materialize(8)) OR substringUTF8(s, 1, 9) != substringUTF8(s, materialize(1), materialize(9)) OR substringUTF8(s, 2, 5) != substringUTF8(s, materialize(2), materialize(5)) OR substringUTF8(s, 8, 8) != substringUTF8(s, materialize(8), materialize(8)) OR substringUTF8(s, 9, 17) != substringUTF8(s, materialize(9), materialize(17)) OR substringUTF8(s, 17, 9) != substringUTF8(s, materialize(17), materialize(9)) OR substringUTF8(s, 2, 4611686018427387904) != substringUTF8(s, materialize(2), materialize(4611686018427387904)) OR substringUTF8(s, 4611686018427387904, 5) != substringUTF8(s, materialize(4611686018427387904), materialize(5))), sum(cityHash64(substringUTF8(s, 1, 1), substringUTF8(s, 1, 8), substringUTF8(s, 1, 9), substringUTF8(s, 2, 5), substringUTF8(s, 8, 8), substringUTF8(s, 9, 17), substringUTF8(s, 17, 9), substringUTF8(s, 2, 4611686018427387904), substringUTF8(s, 4611686018427387904, 5))) FROM slices_ascii;
SELECT countIf(substring(s, 2) != substring(s, materialize(2)) OR substring(s, 9) != substring(s, materialize(9)) OR substring(s, 17) != substring(s, materialize(17)) OR substring(s, 4611686018427387904) != substring(s, materialize(4611686018427387904)) OR substring(s, -1) != substring(s, materialize(-1)) OR substring(s, -4) != substring(s, materialize(-4)) OR substring(s, -9) != substring(s, materialize(-9)) OR substring(s, -17) != substring(s, materialize(-17)) OR substring(s, -4611686018427387904) != substring(s, materialize(-4611686018427387904)) OR substringUTF8(s, 2) != substringUTF8(s, materialize(2)) OR substringUTF8(s, 9) != substringUTF8(s, materialize(9)) OR substringUTF8(s, 17) != substringUTF8(s, materialize(17)) OR substringUTF8(s, 4611686018427387904) != substringUTF8(s, materialize(4611686018427387904)) OR substringUTF8(s, -1) != substringUTF8(s, materialize(-1)) OR substringUTF8(s, -4) != substringUTF8(s, materialize(-4)) OR substringUTF8(s, -9) != substringUTF8(s, materialize(-9)) OR substringUTF8(s, -17) != substringUTF8(s, materialize(-17)) OR substringUTF8(s, -4611686018427387904) != substringUTF8(s, materialize(-4611686018427387904))), sum(cityHash64(substring(s, 2), substring(s, 9), substring(s, 17), substring(s, 4611686018427387904), substring(s, -1), substring(s, -4), substring(s, -9), substring(s, -17), substring(s, -4611686018427387904), substringUTF8(s, 2), substringUTF8(s, 9), substringUTF8(s, 17), substringUTF8(s, 4611686018427387904), substringUTF8(s, -1), substringUTF8(s, -4), substringUTF8(s, -9), substringUTF8(s, -17), substringUTF8(s, -4611686018427387904))) FROM slices_mixed;
SELECT countIf(left(s, 1) != left(s, materialize(1)) OR left(s, 5) != left(s, materialize(5)) OR left(s, 8) != left(s, materialize(8)) OR left(s, 9) != left(s, materialize(9)) OR left(s, 17) != left(s, materialize(17)) OR left(s, 4611686018427387904) != left(s, materialize(4611686018427387904)) OR leftUTF8(s, 1) != leftUTF8(s, materialize(1)) OR leftUTF8(s, 5) != leftUTF8(s, materialize(5)) OR leftUTF8(s, 8) != leftUTF8(s, materialize(8)) OR leftUTF8(s, 9) != leftUTF8(s, materialize(9)) OR leftUTF8(s, 17) != leftUTF8(s, materialize(17)) OR leftUTF8(s, 4611686018427387904) != leftUTF8(s, materialize(4611686018427387904))), sum(cityHash64(left(s, 1), left(s, 5), left(s, 8), left(s, 9), left(s, 17), left(s, 4611686018427387904), leftUTF8(s, 1), leftUTF8(s, 5), leftUTF8(s, 8), leftUTF8(s, 9), leftUTF8(s, 17), leftUTF8(s, 4611686018427387904))) FROM slices_mixed;
SELECT countIf(right(s, 0) != right(s, materialize(0)) OR right(s, 1) != right(s, materialize(1)) OR right(s, 5) != right(s, materialize(5)) OR right(s, 8) != right(s, materialize(8)) OR right(s, 9) != right(s, materialize(9)) OR right(s, 17) != right(s, materialize(17)) OR right(s, 4611686018427387904) != right(s, materialize(4611686018427387904)) OR rightUTF8(s, 0) != rightUTF8(s, materialize(0)) OR rightUTF8(s, 1) != rightUTF8(s, materialize(1)) OR rightUTF8(s, 5) != rightUTF8(s, materialize(5)) OR rightUTF8(s, 8) != rightUTF8(s, materialize(8)) OR rightUTF8(s, 9) != rightUTF8(s, materialize(9)) OR rightUTF8(s, 17) != rightUTF8(s, materialize(17)) OR rightUTF8(s, 4611686018427387904) != rightUTF8(s, materialize(4611686018427387904))), sum(cityHash64(right(s, 0), right(s, 1), right(s, 5), right(s, 8), right(s, 9), right(s, 17), right(s, 4611686018427387904), rightUTF8(s, 0), rightUTF8(s, 1), rightUTF8(s, 5), rightUTF8(s, 8), rightUTF8(s, 9), rightUTF8(s, 17), rightUTF8(s, 4611686018427387904))) FROM slices_mixed;
SELECT countIf(NOT isNotDistinctFrom(substringUTF8(toLowCardinality(s), 2, 5), substringUTF8(toLowCardinality(s), materialize(2), materialize(5))) OR NOT isNotDistinctFrom(leftUTF8(toLowCardinality(s), 9), leftUTF8(toLowCardinality(s), materialize(9))) OR NOT isNotDistinctFrom(rightUTF8(if(number % 7 = 0, NULL, s), 9), rightUTF8(if(number % 7 = 0, NULL, s), materialize(9))) OR NOT isNotDistinctFrom(substring(if(number % 7 = 0, NULL, s), -4), substring(if(number % 7 = 0, NULL, s), materialize(-4)))), sum(cityHash64(substringUTF8(toLowCardinality(s), 2, 5), leftUTF8(toLowCardinality(s), 9), rightUTF8(if(number % 7 = 0, NULL, s), 9), substring(if(number % 7 = 0, NULL, s), -4))) FROM slices_mixed;

-- small blocks
SELECT countIf(substringUTF8(s, 1, 1) != substringUTF8(s, materialize(1), materialize(1)) OR substringUTF8(s, 1, 8) != substringUTF8(s, materialize(1), materialize(8)) OR substringUTF8(s, 1, 9) != substringUTF8(s, materialize(1), materialize(9)) OR substringUTF8(s, 2, 5) != substringUTF8(s, materialize(2), materialize(5)) OR substringUTF8(s, 8, 8) != substringUTF8(s, materialize(8), materialize(8)) OR substringUTF8(s, 9, 17) != substringUTF8(s, materialize(9), materialize(17)) OR substringUTF8(s, 17, 9) != substringUTF8(s, materialize(17), materialize(9)) OR substringUTF8(s, 2, 4611686018427387904) != substringUTF8(s, materialize(2), materialize(4611686018427387904)) OR substringUTF8(s, 4611686018427387904, 5) != substringUTF8(s, materialize(4611686018427387904), materialize(5))), sum(cityHash64(substringUTF8(s, 1, 1), substringUTF8(s, 1, 8), substringUTF8(s, 1, 9), substringUTF8(s, 2, 5), substringUTF8(s, 8, 8), substringUTF8(s, 9, 17), substringUTF8(s, 17, 9), substringUTF8(s, 2, 4611686018427387904), substringUTF8(s, 4611686018427387904, 5))) FROM slices_mixed WHERE number < 2030 SETTINGS max_block_size = 7;
SELECT countIf(left(s, 1) != left(s, materialize(1)) OR left(s, 5) != left(s, materialize(5)) OR left(s, 8) != left(s, materialize(8)) OR left(s, 9) != left(s, materialize(9)) OR left(s, 17) != left(s, materialize(17)) OR left(s, 4611686018427387904) != left(s, materialize(4611686018427387904)) OR leftUTF8(s, 1) != leftUTF8(s, materialize(1)) OR leftUTF8(s, 5) != leftUTF8(s, materialize(5)) OR leftUTF8(s, 8) != leftUTF8(s, materialize(8)) OR leftUTF8(s, 9) != leftUTF8(s, materialize(9)) OR leftUTF8(s, 17) != leftUTF8(s, materialize(17)) OR leftUTF8(s, 4611686018427387904) != leftUTF8(s, materialize(4611686018427387904))), sum(cityHash64(left(s, 1), left(s, 5), left(s, 8), left(s, 9), left(s, 17), left(s, 4611686018427387904), leftUTF8(s, 1), leftUTF8(s, 5), leftUTF8(s, 8), leftUTF8(s, 9), leftUTF8(s, 17), leftUTF8(s, 4611686018427387904))) FROM slices_mixed WHERE number < 2030 SETTINGS max_block_size = 7;
SELECT countIf(right(s, 0) != right(s, materialize(0)) OR right(s, 1) != right(s, materialize(1)) OR right(s, 5) != right(s, materialize(5)) OR right(s, 8) != right(s, materialize(8)) OR right(s, 9) != right(s, materialize(9)) OR right(s, 17) != right(s, materialize(17)) OR right(s, 4611686018427387904) != right(s, materialize(4611686018427387904)) OR rightUTF8(s, 0) != rightUTF8(s, materialize(0)) OR rightUTF8(s, 1) != rightUTF8(s, materialize(1)) OR rightUTF8(s, 5) != rightUTF8(s, materialize(5)) OR rightUTF8(s, 8) != rightUTF8(s, materialize(8)) OR rightUTF8(s, 9) != rightUTF8(s, materialize(9)) OR rightUTF8(s, 17) != rightUTF8(s, materialize(17)) OR rightUTF8(s, 4611686018427387904) != rightUTF8(s, materialize(4611686018427387904))), sum(cityHash64(right(s, 0), right(s, 1), right(s, 5), right(s, 8), right(s, 9), right(s, 17), right(s, 4611686018427387904), rightUTF8(s, 0), rightUTF8(s, 1), rightUTF8(s, 5), rightUTF8(s, 8), rightUTF8(s, 9), rightUTF8(s, 17), rightUTF8(s, 4611686018427387904))) FROM slices_mixed WHERE number < 2030 SETTINGS max_block_size = 7;

DROP VIEW slices_mixed;
DROP VIEW slices_ascii;
