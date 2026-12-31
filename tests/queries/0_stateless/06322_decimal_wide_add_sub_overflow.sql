-- Checked `+` and `-` of `Decimal128`, `Decimal256` and `Decimal512` on boundary values of the backing integers:
-- results that fit must be exact, and every overflow must throw. The overflow oracle uses integer arithmetic only.

SET decimal_check_overflow = 1;

SELECT '-- Decimal(38, 0)';

DROP TABLE IF EXISTS vals_128;
DROP TABLE IF EXISTS pairs_128;
DROP TABLE IF EXISTS ok_add_128;
DROP TABLE IF EXISTS ok_sub_128;
DROP TABLE IF EXISTS c_128;
CREATE TABLE vals_128 (v Int128) ENGINE = Memory;
INSERT INTO vals_128 SELECT DISTINCT arrayJoin(arrayConcat(
    [toInt128(0), 1, -1, 2, -2, bitShiftLeft(toInt128(1), 127), bitShiftLeft(toInt128(1), 127) + 1, bitNot(bitShiftLeft(toInt128(1), 127)), bitNot(bitShiftLeft(toInt128(1), 127)) - 1],
    arrayFlatten(arrayMap(k -> arrayMap(e -> bitShiftLeft(toInt128(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126])),
    arrayFlatten(arrayMap(k -> arrayMap(e -> -bitShiftLeft(toInt128(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126]))));

CREATE TABLE pairs_128 (a Int128, b Int128, ovf_add Bool, ovf_sub Bool) ENGINE = Memory;
-- The exact sum and difference fit into Int256.
INSERT INTO pairs_128 SELECT x.v, y.v,
    NOT (toInt256(x.v) + toInt256(y.v) BETWEEN toInt256(bitShiftLeft(toInt128(1), 127)) AND toInt256(bitNot(bitShiftLeft(toInt128(1), 127)))),
    NOT (toInt256(x.v) - toInt256(y.v) BETWEEN toInt256(bitShiftLeft(toInt128(1), 127)) AND toInt256(bitNot(bitShiftLeft(toInt128(1), 127))))
FROM vals_128 AS x CROSS JOIN vals_128 AS y;
CREATE TABLE ok_add_128 ENGINE = Memory AS SELECT a, b FROM pairs_128 WHERE NOT ovf_add;
CREATE TABLE ok_sub_128 ENGINE = Memory AS SELECT a, b FROM pairs_128 WHERE NOT ovf_sub;
SELECT count(), countIf(ovf_add), countIf(ovf_sub) FROM pairs_128;

-- Pairs whose result fits, both operands columns: the result is exact.
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(38, 0)') + reinterpret(b, 'Decimal(38, 0)'), 'Int128') != a + b) FROM ok_add_128;
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(38, 0)') - reinterpret(b, 'Decimal(38, 0)'), 'Int128') != a - b) FROM ok_sub_128;
-- One operand a constant.
SELECT count(), countIf(reinterpret(reinterpret(v, 'Decimal(38, 0)') + reinterpret(bitNot(bitShiftLeft(toInt128(1), 127)), 'Decimal(38, 0)'), 'Int128') != v + bitNot(bitShiftLeft(toInt128(1), 127))) FROM vals_128 WHERE v <= 0;
SELECT count(), countIf(reinterpret(reinterpret(bitShiftLeft(toInt128(1), 127), 'Decimal(38, 0)') - reinterpret(v, 'Decimal(38, 0)'), 'Int128') != bitShiftLeft(toInt128(1), 127) - v) FROM vals_128 WHERE v <= 0;
SELECT reinterpret(v, 'Decimal(38, 0)') + reinterpret(bitNot(bitShiftLeft(toInt128(1), 127)), 'Decimal(38, 0)') FROM vals_128 WHERE v > 0 FORMAT Null; -- { serverError DECIMAL_OVERFLOW }

-- Every class of overflow throws.
CREATE TABLE c_128 (hi Decimal(38, 0), lo Decimal(38, 0), q Decimal(38, 0)) ENGINE = Memory;
INSERT INTO c_128 SELECT reinterpret(bitNot(bitShiftLeft(toInt128(1), 127)), 'Decimal(38, 0)'), reinterpret(bitShiftLeft(toInt128(1), 127), 'Decimal(38, 0)'), reinterpret(bitShiftLeft(toInt128(1), 126), 'Decimal(38, 0)');
SELECT hi + toDecimal128(1, 0) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT hi + hi FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + toDecimal128(-1, 0) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + lo FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT (hi - toDecimal128(5, 0)) + toDecimal128(6, 0) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT q + q FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT -q + -(q + toDecimal128(1, 0)) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT lo - toDecimal128(1, 0) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT hi - toDecimal128(-1, 0) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal128(0, 0) - lo FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal128(-2, 0) - hi FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT q - -q FROM c_128; -- { serverError DECIMAL_OVERFLOW }
-- The neighbours that do not overflow.
SELECT arrayJoin([hi + toDecimal128(-1, 0), lo + toDecimal128(1, 0), hi + lo, toDecimal128(-1, 0) - hi, toDecimal128(-1, 0) - lo, hi - hi, lo - lo, q + (q - toDecimal128(1, 0))]) FROM c_128;
SELECT arrayDifference([lo, hi]) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT arrayDifference([hi, lo]) FROM c_128; -- { serverError DECIMAL_OVERFLOW }
SELECT arrayDifference([hi, hi - toDecimal128(1, 0), toDecimal128(0, 0)]), arrayDifference([lo, lo + toDecimal128(1, 0), toDecimal128(0, 0)]) FROM c_128;

SELECT '-- Decimal(76, 0)';

DROP TABLE IF EXISTS vals_256;
DROP TABLE IF EXISTS pairs_256;
DROP TABLE IF EXISTS ok_add_256;
DROP TABLE IF EXISTS ok_sub_256;
DROP TABLE IF EXISTS c_256;
CREATE TABLE vals_256 (v Int256) ENGINE = Memory;
INSERT INTO vals_256 SELECT DISTINCT arrayJoin(arrayConcat(
    [toInt256(0), 1, -1, 2, -2, bitShiftLeft(toInt256(1), 255), bitShiftLeft(toInt256(1), 255) + 1, bitNot(bitShiftLeft(toInt256(1), 255)), bitNot(bitShiftLeft(toInt256(1), 255)) - 1],
    arrayFlatten(arrayMap(k -> arrayMap(e -> bitShiftLeft(toInt256(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126, 127, 128, 191, 192, 254])),
    arrayFlatten(arrayMap(k -> arrayMap(e -> -bitShiftLeft(toInt256(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126, 127, 128, 191, 192, 254]))));

CREATE TABLE pairs_256 (a Int256, b Int256, ovf_add Bool, ovf_sub Bool) ENGINE = Memory;
-- The exact sum and difference fit into Int512.
INSERT INTO pairs_256 SELECT x.v, y.v,
    NOT (toInt512(x.v) + toInt512(y.v) BETWEEN toInt512(bitShiftLeft(toInt256(1), 255)) AND toInt512(bitNot(bitShiftLeft(toInt256(1), 255)))),
    NOT (toInt512(x.v) - toInt512(y.v) BETWEEN toInt512(bitShiftLeft(toInt256(1), 255)) AND toInt512(bitNot(bitShiftLeft(toInt256(1), 255))))
FROM vals_256 AS x CROSS JOIN vals_256 AS y;
CREATE TABLE ok_add_256 ENGINE = Memory AS SELECT a, b FROM pairs_256 WHERE NOT ovf_add;
CREATE TABLE ok_sub_256 ENGINE = Memory AS SELECT a, b FROM pairs_256 WHERE NOT ovf_sub;
SELECT count(), countIf(ovf_add), countIf(ovf_sub) FROM pairs_256;

-- Pairs whose result fits, both operands columns: the result is exact.
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(76, 0)') + reinterpret(b, 'Decimal(76, 0)'), 'Int256') != a + b) FROM ok_add_256;
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(76, 0)') - reinterpret(b, 'Decimal(76, 0)'), 'Int256') != a - b) FROM ok_sub_256;
-- One operand a constant.
SELECT count(), countIf(reinterpret(reinterpret(v, 'Decimal(76, 0)') + reinterpret(bitNot(bitShiftLeft(toInt256(1), 255)), 'Decimal(76, 0)'), 'Int256') != v + bitNot(bitShiftLeft(toInt256(1), 255))) FROM vals_256 WHERE v <= 0;
SELECT count(), countIf(reinterpret(reinterpret(bitShiftLeft(toInt256(1), 255), 'Decimal(76, 0)') - reinterpret(v, 'Decimal(76, 0)'), 'Int256') != bitShiftLeft(toInt256(1), 255) - v) FROM vals_256 WHERE v <= 0;
SELECT reinterpret(v, 'Decimal(76, 0)') + reinterpret(bitNot(bitShiftLeft(toInt256(1), 255)), 'Decimal(76, 0)') FROM vals_256 WHERE v > 0 FORMAT Null; -- { serverError DECIMAL_OVERFLOW }

-- Every class of overflow throws.
CREATE TABLE c_256 (hi Decimal(76, 0), lo Decimal(76, 0), q Decimal(76, 0)) ENGINE = Memory;
INSERT INTO c_256 SELECT reinterpret(bitNot(bitShiftLeft(toInt256(1), 255)), 'Decimal(76, 0)'), reinterpret(bitShiftLeft(toInt256(1), 255), 'Decimal(76, 0)'), reinterpret(bitShiftLeft(toInt256(1), 254), 'Decimal(76, 0)');
SELECT hi + toDecimal256(1, 0) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT hi + hi FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + toDecimal256(-1, 0) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + lo FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT (hi - toDecimal256(5, 0)) + toDecimal256(6, 0) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT q + q FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT -q + -(q + toDecimal256(1, 0)) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT lo - toDecimal256(1, 0) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT hi - toDecimal256(-1, 0) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal256(0, 0) - lo FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal256(-2, 0) - hi FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT q - -q FROM c_256; -- { serverError DECIMAL_OVERFLOW }
-- The neighbours that do not overflow.
SELECT arrayJoin([hi + toDecimal256(-1, 0), lo + toDecimal256(1, 0), hi + lo, toDecimal256(-1, 0) - hi, toDecimal256(-1, 0) - lo, hi - hi, lo - lo, q + (q - toDecimal256(1, 0))]) FROM c_256;
SELECT arrayDifference([lo, hi]) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT arrayDifference([hi, lo]) FROM c_256; -- { serverError DECIMAL_OVERFLOW }
SELECT arrayDifference([hi, hi - toDecimal256(1, 0), toDecimal256(0, 0)]), arrayDifference([lo, lo + toDecimal256(1, 0), toDecimal256(0, 0)]) FROM c_256;

SELECT '-- Decimal(153, 0)';

DROP TABLE IF EXISTS vals_512;
DROP TABLE IF EXISTS pairs_512;
DROP TABLE IF EXISTS ok_add_512;
DROP TABLE IF EXISTS ok_sub_512;
DROP TABLE IF EXISTS c_512;
CREATE TABLE vals_512 (v Int512) ENGINE = Memory;
INSERT INTO vals_512 SELECT DISTINCT arrayJoin(arrayConcat(
    [toInt512(0), 1, -1, 2, -2, bitShiftLeft(toInt512(1), 511), bitShiftLeft(toInt512(1), 511) + 1, bitNot(bitShiftLeft(toInt512(1), 511)), bitNot(bitShiftLeft(toInt512(1), 511)) - 1],
    arrayFlatten(arrayMap(k -> arrayMap(e -> bitShiftLeft(toInt512(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126, 127, 128, 191, 192, 255, 256, 383, 384, 510])),
    arrayFlatten(arrayMap(k -> arrayMap(e -> -bitShiftLeft(toInt512(1), k) + e, [-1, 0, 1]), [62, 63, 64, 65, 126, 127, 128, 191, 192, 255, 256, 383, 384, 510]))));

CREATE TABLE pairs_512 (a Int512, b Int512, ovf_add Bool, ovf_sub Bool) ENGINE = Memory;
-- No wider integer type: compare with the bounds, clamping so that no operation of the oracle wraps.
INSERT INTO pairs_512 SELECT x.v AS a, y.v AS b,
    (b > 0 AND a > bitNot(bitShiftLeft(toInt512(1), 511)) - greatest(b, toInt512(0))) OR (b < 0 AND a < bitShiftLeft(toInt512(1), 511) - least(b, toInt512(0))),
    (b < 0 AND a > bitNot(bitShiftLeft(toInt512(1), 511)) + least(b, toInt512(0))) OR (b > 0 AND a < bitShiftLeft(toInt512(1), 511) + greatest(b, toInt512(0)))
FROM vals_512 AS x CROSS JOIN vals_512 AS y;
CREATE TABLE ok_add_512 ENGINE = Memory AS SELECT a, b FROM pairs_512 WHERE NOT ovf_add;
CREATE TABLE ok_sub_512 ENGINE = Memory AS SELECT a, b FROM pairs_512 WHERE NOT ovf_sub;
SELECT count(), countIf(ovf_add), countIf(ovf_sub) FROM pairs_512;

-- Pairs whose result fits, both operands columns: the result is exact.
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(153, 0)') + reinterpret(b, 'Decimal(153, 0)'), 'Int512') != a + b) FROM ok_add_512;
SELECT count(), countIf(reinterpret(reinterpret(a, 'Decimal(153, 0)') - reinterpret(b, 'Decimal(153, 0)'), 'Int512') != a - b) FROM ok_sub_512;
-- One operand a constant.
SELECT count(), countIf(reinterpret(reinterpret(v, 'Decimal(153, 0)') + reinterpret(bitNot(bitShiftLeft(toInt512(1), 511)), 'Decimal(153, 0)'), 'Int512') != v + bitNot(bitShiftLeft(toInt512(1), 511))) FROM vals_512 WHERE v <= 0;
SELECT count(), countIf(reinterpret(reinterpret(bitShiftLeft(toInt512(1), 511), 'Decimal(153, 0)') - reinterpret(v, 'Decimal(153, 0)'), 'Int512') != bitShiftLeft(toInt512(1), 511) - v) FROM vals_512 WHERE v <= 0;
SELECT reinterpret(v, 'Decimal(153, 0)') + reinterpret(bitNot(bitShiftLeft(toInt512(1), 511)), 'Decimal(153, 0)') FROM vals_512 WHERE v > 0 FORMAT Null; -- { serverError DECIMAL_OVERFLOW }

-- Every class of overflow throws.
CREATE TABLE c_512 (hi Decimal(153, 0), lo Decimal(153, 0), q Decimal(153, 0)) ENGINE = Memory;
INSERT INTO c_512 SELECT reinterpret(bitNot(bitShiftLeft(toInt512(1), 511)), 'Decimal(153, 0)'), reinterpret(bitShiftLeft(toInt512(1), 511), 'Decimal(153, 0)'), reinterpret(bitShiftLeft(toInt512(1), 510), 'Decimal(153, 0)');
SELECT hi + toDecimal512(1, 0) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT hi + hi FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + toDecimal512(-1, 0) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT lo + lo FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT (hi - toDecimal512(5, 0)) + toDecimal512(6, 0) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT q + q FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT -q + -(q + toDecimal512(1, 0)) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT lo - toDecimal512(1, 0) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT hi - toDecimal512(-1, 0) FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512(0, 0) - lo FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512(-2, 0) - hi FROM c_512; -- { serverError DECIMAL_OVERFLOW }
SELECT q - -q FROM c_512; -- { serverError DECIMAL_OVERFLOW }
-- The neighbours that do not overflow.
SELECT arrayJoin([hi + toDecimal512(-1, 0), lo + toDecimal512(1, 0), hi + lo, toDecimal512(-1, 0) - hi, toDecimal512(-1, 0) - lo, hi - hi, lo - lo, q + (q - toDecimal512(1, 0))]) FROM c_512;

SELECT '-- Decimal128 values within the precision';
SELECT toDecimal128('99999999999999999999999999999999999999', 0) + toDecimal128('70141183460469231731687303715884105728', 0);
SELECT toDecimal128('99999999999999999999999999999999999999', 0) + toDecimal128('70141183460469231731687303715884105729', 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal128('9999999999999999999999999999999999999.9', 1) + toDecimal128('7014118346046923173168730371588410572', 0);
SELECT toDecimal128('9999999999999999999999999999999999999.9', 1) + toDecimal128('7014118346046923173168730371588410573', 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal128('-99999999999999999999999999999999999999', 0) - toDecimal128('70141183460469231731687303715884105729', 0);
SELECT toDecimal128('-99999999999999999999999999999999999999', 0) - toDecimal128('70141183460469231731687303715884105730', 0); -- { serverError DECIMAL_OVERFLOW }

DROP TABLE vals_128;
DROP TABLE pairs_128;
DROP TABLE ok_add_128;
DROP TABLE ok_sub_128;
DROP TABLE c_128;
DROP TABLE vals_256;
DROP TABLE pairs_256;
DROP TABLE ok_add_256;
DROP TABLE ok_sub_256;
DROP TABLE c_256;
DROP TABLE vals_512;
DROP TABLE pairs_512;
DROP TABLE ok_add_512;
DROP TABLE ok_sub_512;
DROP TABLE c_512;
