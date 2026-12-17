-- Regression test for intDiv(unsigned_variable, signed_constant) monotonicity in key analysis.
-- Each query prints 1 when the index-pruned count matches the full-scan ground truth.
-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_intdiv_mono;

-- UInt64 straddling 2^63 (the original AST fuzzer shape). Must not LOGICAL_ERROR and must not over-prune.
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (9223372036854775806), (9223372036854775807), (9223372036854775808), (9223372036854775809), (18446744073709551615);

SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt128(-9223372036854775807)) IN (0, 1))
     = (SELECT countIf(intDiv(a, toInt128(-9223372036854775807)) IN (0, 1)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt128(-9223372036854775807)) NOT IN (0, 1))
     = (SELECT countIf(intDiv(a, toInt128(-9223372036854775807)) NOT IN (0, 1)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 1000000000000000000) IN (9))
     = (SELECT countIf(intDiv(a, 1000000000000000000) IN (9)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM (SELECT a, toString(a) AS b FROM t_intdiv_mono) WHERE (intDiv(a, toInt128(-9223372036854775807)), b) NOT IN ((1, 'x'), (0, 'y')))
     = (SELECT countIf((intDiv(a, toInt128(-9223372036854775807)), toString(a)) NOT IN ((1, 'x'), (0, 'y'))) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- UInt8 over the whole domain: the IN with no other key bound exercises the unbounded (null, null) range.
CREATE TABLE t_intdiv_mono (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(256);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt16(100)) IN (1))
     = (SELECT countIf(intDiv(a, toInt16(100)) IN (1)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt16(100)) IN (0))
     = (SELECT countIf(intDiv(a, toInt16(100)) IN (0)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt16(-100)) IN (0, 1, -1))
     = (SELECT countIf(intDiv(a, toInt16(-100)) IN (0, 1, -1)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- UInt32 crossing 2^31 in one granule, with NOT IN, which surfaces over-pruning that IN does not.
CREATE TABLE t_intdiv_mono (a UInt32) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;
INSERT INTO t_intdiv_mono VALUES (100), (2147483647), (2147483648), (4000000000), (4294967295);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(2000000000)) NOT IN (0))
     = (SELECT countIf(intDiv(a, toInt64(2000000000)) NOT IN (0)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(-2000000000)) NOT IN (0))
     = (SELECT countIf(intDiv(a, toInt64(-2000000000)) NOT IN (0)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Sanity: a UInt range that stays below the wrap point must still prune (monotonic inference preserved).
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(100);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 10) IN (3))
     = (SELECT countIf(intDiv(a, 10) IN (3)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Sanity: signed dividend never wraps, so intDiv(Int64, constant) stays monotonic and prunes correctly.
CREATE TABLE t_intdiv_mono (a Int64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number - 50 FROM numbers(100);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 10) IN (0))
     = (SELECT countIf(intDiv(a, 10) IN (0)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- A Float divisor must NOT be treated as wrapping: intDiv(UInt64, 10.0) gets an Int64 result type
-- (Float64 is signed), but DivideIntegralImpl computes it through floating point, so there is no
-- discontinuity at 2^63 and the function stays monotonic over the whole UInt64 domain. The guard must
-- gate on the divisor being a signed integer, not on the signed result type, otherwise it falsely
-- disables key/read-in-order pruning here. The first query asserts the index count matches ground truth;
-- the second asserts read-in-order still keeps intDiv in the prefix sort, so exactly one Prefix sort
-- description line appears (prints 1 when monotonic). It counts the filtered plan rows rather than a
-- fixed substring because intDiv renders as the DIV operator in the sort description.
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(1000);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 10.0) IN (5))
     = (SELECT countIf(intDiv(a, 10.0) IN (5)) FROM t_intdiv_mono);
SELECT count()
       FROM (EXPLAIN actions = 1 SELECT a FROM t_intdiv_mono ORDER BY intDiv(a, 10.0)
             SETTINGS optimize_read_in_order = 1)
       WHERE explain LIKE '%Prefix sort description%';

DROP TABLE t_intdiv_mono;

-- Signed dividend with an unsigned constant divisor whose high bit is set: monotonic increasing.
CREATE TABLE t_intdiv_mono (a Int8) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number - 127 FROM numbers(255);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(200)) IN (1, 2))
     = (SELECT countIf(intDiv(a, toUInt8(200)) IN (1, 2)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(200)) NOT IN (0))
     = (SELECT countIf(intDiv(a, toUInt8(200)) NOT IN (0)) FROM t_intdiv_mono);
-- Read-in-order keeps intDiv in the prefix sort under DESC (exactly one Prefix sort description line).
SELECT count()
       FROM (EXPLAIN actions = 1 SELECT a FROM t_intdiv_mono ORDER BY intDiv(a, toUInt8(200)) DESC
             SETTINGS optimize_read_in_order = 1)
       WHERE explain LIKE '%Prefix sort description%';
-- High bit not set: prunes correctly too.
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(100)) IN (0, 1))
     = (SELECT countIf(intDiv(a, toUInt8(100)) IN (0, 1)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- sizeof(dividend) > sizeof(divisor): the unsigned divisor widens into the signed dividend type and stays
-- positive (no reinterpretation), so intDiv(Int16, toUInt8(200)) divides by +200 and stays increasing.
CREATE TABLE t_intdiv_mono (a Int16) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number - 100 FROM numbers(200);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(200)) IN (0))
     = (SELECT countIf(intDiv(a, toUInt8(200)) IN (0)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Wider width: Int32 dividend with a UInt32 divisor whose high bit is set (3e9).
CREATE TABLE t_intdiv_mono (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;
INSERT INTO t_intdiv_mono SELECT number - 500 FROM numbers(1000);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt32(3000000000)) IN (0))
     = (SELECT countIf(intDiv(a, toUInt32(3000000000)) IN (0)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Decimal divisor: intDiv computes in the decimal's native signed width (DecimalBinaryOperation feeds both
-- operands into DivideIntegralImpl<NativeResultType, NativeResultType>), casting the dividend into that
-- width, so a UInt64 dividend >= 2^63 reinterprets as negative, and the wrap boundary depends on the
-- decimal width and scale rather than the dividend width. intDiv must
-- therefore not be reported monotonic for a Decimal divisor, otherwise key analysis builds a reversed Range
-- and aborts with Invalid binary search result in MergeTreeSetIndex (or silently over-prunes in release).
-- With `decimal_check_overflow = 1` (the default) an operand that does not fit the native width now raises
-- `DECIMAL_OVERFLOW` instead of wrapping, so every `Decimal` probe from here on runs with the check disabled.
SET decimal_check_overflow = 0;
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (9223372036854775806), (9223372036854775807), (9223372036854775808), (9223372036854775809), (18446744073709551615);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toDecimal64(1000000000000000000, 0)) IN (9))
     = (SELECT countIf(intDiv(a, toDecimal64(1000000000000000000, 0)) IN (9)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toDecimal64(1000000000000000000, 0)) NOT IN (0, 1))
     = (SELECT countIf(intDiv(a, toDecimal64(1000000000000000000, 0)) NOT IN (0, 1)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Sibling of the above with a signed dividend and a narrower Decimal divisor: the compute width is the
-- decimal's native width (Int32 for Decimal32), so an Int64 value >= 2^31 truncates/wraps there even though
-- the dividend is signed. Same guard (no monotonicity for a Decimal divisor) keeps this correct.
CREATE TABLE t_intdiv_mono (a Int64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (2147483646), (2147483647), (2147483648), (2147483649), (4294967296);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toDecimal32(1000000, 0)) IN (2147))
     = (SELECT countIf(intDiv(a, toDecimal32(1000000, 0)) IN (2147)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- A `Decimal` dividend with an integer divisor still prunes when the divisor survives the cast into the
-- dividend's native width (`Int64` here), so this monotonic case keeps its pruning.
CREATE TABLE t_intdiv_mono (a Decimal64(0)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (10), (20), (30), (40), (50);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(10)) IN (2))
     = (SELECT countIf(intDiv(a, toInt64(10)) IN (2)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- divide by a Decimal divisor wraps like intDiv: it takes the same DivideIntegralImpl integral path and
-- reinterprets a UInt64 dividend >= 2^63 as negative, so it must be non-monotonic. Otherwise key analysis
-- throws Invalid binary search result in MergeTreeSetIndex (aborts in debug/sanitizer) or over-prunes.
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (9223372036854775806), (9223372036854775807), (9223372036854775808), (9223372036854775809), (18446744073709551615);
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, toDecimal64(1000000000000000000, 0)) IN (9))
     = (SELECT countIf(divide(a, toDecimal64(1000000000000000000, 0)) IN (9)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, toDecimal64(1000000000000000000, 0)) NOT IN (0, 1))
     = (SELECT countIf(divide(a, toDecimal64(1000000000000000000, 0)) NOT IN (0, 1)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- Sibling: signed dividend, narrower Decimal divisor. The compute width is the decimal's native width, so an
-- Int64 value >= 2^31 wraps at Int32 even though the dividend is signed. Same guard keeps it correct.
CREATE TABLE t_intdiv_mono (a Int64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono VALUES (2147483646), (2147483647), (2147483648), (2147483649), (4294967296);
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, toDecimal32(1000000, 0)) IN (2147))
     = (SELECT countIf(divide(a, toDecimal32(1000000, 0)) IN (2147)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- divide by a Float divisor stays monotonic (floating-point compute, no wrap): pruning must be preserved.
-- The EXPLAIN assertion checks pruning is actually enabled (a subset of granules read); the ground-truth
-- comparison alone cannot detect a disabled index because a full scan also returns the correct count.
CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(100);
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, 10.0) IN (5))
     = (SELECT countIf(divide(a, 10.0) IN (5)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_intdiv_mono WHERE divide(a, 10.0) IN (5))
       WHERE explain LIKE '%Granules: 2/100%';

DROP TABLE t_intdiv_mono;

-- `Decimal` dividend with an integer divisor that survives the cast into the dividend's native width
-- (`Int64` here) stays monotonic: pruning preserved, and the `EXPLAIN` assertion confirms the index is used.
CREATE TABLE t_intdiv_mono (a Decimal64(0)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(100);
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, toInt64(10)) IN (5))
     = (SELECT countIf(divide(a, toInt64(10)) IN (5)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_intdiv_mono WHERE divide(a, toInt64(10)) IN (5))
       WHERE explain LIKE '%Granules: 11/100%';

DROP TABLE t_intdiv_mono;

-- `Decimal` dividend with an integer constant divisor: the division computes in the DECIMAL's own native
-- signed width (`Int32` for every `Decimal32`, whatever the divisor's own type is) and the divisor is cast
-- into that width, so `intDiv(Decimal32, -9223372036854775807)` divides by +1 and INCREASES while the raw
-- literal says it decreases. Key analysis then inverts the range and either aborts with
-- `Invalid binary search result in MergeTreeSetIndex` (set atom, debug only) or silently drops every
-- matching granule (range atom, every build). Both truncation directions are covered:
-- -9223372036854775807 casts to +1 and 9223372036854775807 casts to -1, so the defect does not depend
-- on the literal's own sign.
CREATE TABLE t_intdiv_mono (a Decimal(5, 4)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 2;
INSERT INTO t_intdiv_mono SELECT toDecimal32(number, 4) FROM numbers(10);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -9223372036854775807) NOT IN (3))
     = (SELECT countIf(intDiv(a, -9223372036854775807) NOT IN (3)) FROM t_intdiv_mono)
SETTINGS use_lightweight_primary_key_index_analysis = 0;
-- The sparse overload of `MergeTreeSetIndex::checkInRange` consumes the same chain result. This arm and
-- the range atom below also reach the separate variable / constant branch that handles an infinite
-- endpoint, so they are the arms that keep both copies of the guard in step.
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -9223372036854775807) IN (3))
     = (SELECT countIf(intDiv(a, -9223372036854775807) IN (3)) FROM t_intdiv_mono)
SETTINGS use_lightweight_primary_key_index_analysis = 1;
-- A range atom reaches no assertion at all, so a reversed range there is silent wrong results.
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -9223372036854775807) > 4)
     = (SELECT countIf(intDiv(a, -9223372036854775807) > 4) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 9223372036854775807) NOT IN (-3))
     = (SELECT countIf(intDiv(a, 9223372036854775807) NOT IN (-3)) FROM t_intdiv_mono);
-- `divide` takes the same integral decimal path as `intDiv`.
SELECT (SELECT count() FROM t_intdiv_mono WHERE divide(a, -9223372036854775807) NOT IN (3))
     = (SELECT countIf(divide(a, -9223372036854775807) NOT IN (3)) FROM t_intdiv_mono);
-- A constant that survives the cast keeps its pruning: the index reads 2 of 5 granules, not all 5.
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 3) IN (1))
     = (SELECT countIf(intDiv(a, 3) IN (1)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(a) FROM t_intdiv_mono WHERE intDiv(a, 3) IN (1))
       WHERE explain LIKE '%Granules: 2/5%';
-- A `Float` divisor converts both operands to `Float64` instead, so it never truncates and must keep pruning.
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 3.0) IN (1))
     = (SELECT countIf(intDiv(a, 3.0) IN (1)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(a) FROM t_intdiv_mono WHERE intDiv(a, 3.0) IN (1))
       WHERE explain LIKE '%Granules: 2/5%';

DROP TABLE t_intdiv_mono;

-- Reversed key: the direction claim and `KeyOrder` both feed `Range::invert`, so cover `DESC` as well.
CREATE TABLE t_intdiv_mono (a Decimal(5, 4)) ENGINE = MergeTree ORDER BY a DESC SETTINGS index_granularity = 2;
INSERT INTO t_intdiv_mono SELECT toDecimal32(number, 4) FROM numbers(10);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -9223372036854775807) NOT IN (3))
     = (SELECT countIf(intDiv(a, -9223372036854775807) NOT IN (3)) FROM t_intdiv_mono);

DROP TABLE t_intdiv_mono;

-- A wider `Decimal` has a wider native width, so the same constant survives the cast there and the
-- direction claim stays correct: `Decimal64` computes in `Int64` and keeps both its answer and its pruning.
CREATE TABLE t_intdiv_mono (a Decimal(18, 4)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 2;
INSERT INTO t_intdiv_mono SELECT toDecimal64(number, 4) FROM numbers(10);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -9223372036854775807) NOT IN (3))
     = (SELECT countIf(intDiv(a, -9223372036854775807) NOT IN (3)) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
     = (SELECT countIf(intDiv(a, -3) IN (-2)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(a) FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
       WHERE explain LIKE '%Granules: 3/5%';

DROP TABLE t_intdiv_mono;

-- `Decimal128` and `Decimal256` dividends truncate through the wider arms of the same width switch: an
-- all-ones unsigned constant casts to -1, so the direction reverses as it does for `Decimal32` above.
-- The constant must arrive as a string, because a literal this wide parses as `Float64`.
CREATE TABLE t_intdiv_mono (a Decimal(38, 4)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 2;
INSERT INTO t_intdiv_mono SELECT toDecimal128(number, 4) FROM numbers(10);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt128('340282366920938463463374607431768211455')) < -4)
     = (SELECT countIf(intDiv(a, toUInt128('340282366920938463463374607431768211455')) < -4) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
     = (SELECT countIf(intDiv(a, -3) IN (-2)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(a) FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
       WHERE explain LIKE '%Granules: 3/5%';

DROP TABLE t_intdiv_mono;

CREATE TABLE t_intdiv_mono (a Decimal(76, 4)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 2;
INSERT INTO t_intdiv_mono SELECT toDecimal256(number, 4) FROM numbers(10);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')) < -4)
     = (SELECT countIf(intDiv(a, toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')) < -4) FROM t_intdiv_mono);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
     = (SELECT countIf(intDiv(a, -3) IN (-2)) FROM t_intdiv_mono);
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(a) FROM t_intdiv_mono WHERE intDiv(a, -3) IN (-2))
       WHERE explain LIKE '%Granules: 3/5%';

DROP TABLE t_intdiv_mono;

SET decimal_check_overflow = 1;

-- A unit divisor wraps the quotient out of the signed result type at one point: between 2^(w-1) - 1 and 2^(w-1)
-- for 1, between 2^(w-1) and 2^(w-1) + 1 for -1. Each query prints 1 when the count read through the primary key
-- equals the count from an identical `Memory` table.
CREATE TABLE t_intdiv_mono (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE m_intdiv_mono (a UInt8) ENGINE = Memory;
INSERT INTO t_intdiv_mono SELECT number + 126 FROM numbers(6);
INSERT INTO m_intdiv_mono SELECT number + 126 FROM numbers(6);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -1) = -128) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, -1) = -128);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -1) = 127) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, -1) = 127);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, -1) NOT IN (-127, -126)) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, -1) NOT IN (-127, -126));
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 1) = -128) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, 1) = -128);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, 1) = 127) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, 1) = 127);
DROP TABLE t_intdiv_mono;
DROP TABLE m_intdiv_mono;

CREATE TABLE t_intdiv_mono (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE m_intdiv_mono (a UInt64) ENGINE = Memory;
INSERT INTO t_intdiv_mono SELECT number + 9223372036854775806 FROM numbers(6);
INSERT INTO m_intdiv_mono SELECT number + 9223372036854775806 FROM numbers(6);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(-1)) = -9223372036854775808) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, toInt64(-1)) = -9223372036854775808);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(-1)) = 9223372036854775807) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, toInt64(-1)) = 9223372036854775807);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toInt64(1)) = -9223372036854775808) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, toInt64(1)) = -9223372036854775808);
DROP TABLE t_intdiv_mono;
DROP TABLE m_intdiv_mono;

-- An unsigned constant divisor divides a signed dividend as it is: `intDiv(a, toUInt8(128))` increases.
CREATE TABLE t_intdiv_mono (a Int8) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE m_intdiv_mono (a Int8) ENGINE = Memory;
INSERT INTO t_intdiv_mono SELECT arrayJoin([-128, -127, -126, -125, -124, -123, -122, -121, -120, 0, 1, 2, 3, 4, 5]);
INSERT INTO m_intdiv_mono SELECT arrayJoin([-128, -127, -126, -125, -124, -123, -122, -121, -120, 0, 1, 2, 3, 4, 5]);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(128)) = -1) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, toUInt8(128)) = -1);
SELECT (SELECT count() FROM t_intdiv_mono WHERE intDiv(a, toUInt8(128)) NOT IN (0)) = (SELECT count() FROM m_intdiv_mono WHERE intDiv(a, toUInt8(128)) NOT IN (0));
DROP TABLE t_intdiv_mono;
DROP TABLE m_intdiv_mono;

-- Any other signed constant divisor of an unsigned dividend is exact, so read-in-order keeps intDiv in the prefix sort.
CREATE TABLE t_intdiv_mono (a UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_intdiv_mono SELECT number FROM numbers(10);
SELECT count()
       FROM (EXPLAIN actions = 1 SELECT a FROM t_intdiv_mono ORDER BY intDiv(a, -2)
             SETTINGS optimize_read_in_order = 1)
       WHERE explain LIKE '%Prefix sort description%';
DROP TABLE t_intdiv_mono;
