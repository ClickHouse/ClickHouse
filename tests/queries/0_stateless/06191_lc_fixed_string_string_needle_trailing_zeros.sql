-- A `String` needle and `FixedString` elements meet as `String`, which keeps the trailing zero padding of the elements.
-- The fast path over a `LowCardinality` dictionary must give the same answers as the plain one.

SELECT
    has([toFixedString('V0', 3)], 'V0') AS plain,
    has(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(FixedString(3)))), 'V0') AS lc;

SELECT
    has([toFixedString('V0', 3)], 'V0\0') AS plain,
    has(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(FixedString(3)))), 'V0\0') AS lc;

SELECT
    has([toFixedString('V0', 3)], 'V0\0\0') AS plain,
    has(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(FixedString(3)))), 'V0\0\0') AS lc;

SELECT
    indexOf([toFixedString('a', 2), toFixedString('ab', 2)], 'ab') AS plain,
    indexOf(CAST([toFixedString('a', 2), toFixedString('ab', 2)] AS Array(LowCardinality(FixedString(2)))), 'ab') AS lc;

SELECT
    indexOf([toFixedString('a', 2), toFixedString('ab', 2)], 'a') AS plain,
    indexOf(CAST([toFixedString('a', 2), toFixedString('ab', 2)] AS Array(LowCardinality(FixedString(2)))), 'a') AS lc;

SELECT
    has([toFixedString('V0', 3)], toNullable('V0')) AS plain,
    has(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(Nullable(FixedString(3))))), toNullable('V0')) AS lc;

SELECT
    mapContainsValue(map(1, toFixedString('V0', 3)), 'V0') AS plain,
    mapContainsValue(CAST(map(1, toFixedString('V0', 3)) AS Map(UInt8, LowCardinality(FixedString(3)))), 'V0') AS lc;

SELECT
    mapContainsValue(map(1, toFixedString('V0', 3)), 'V0\0') AS plain,
    mapContainsValue(CAST(map(1, toFixedString('V0', 3)) AS Map(UInt8, LowCardinality(FixedString(3)))), 'V0\0') AS lc;

SELECT
    hasAny([toFixedString('V0', 3)], ['V0']) AS plain,
    hasAny(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(FixedString(3)))), ['V0']) AS lc;

SELECT
    hasAll([toFixedString('V0', 3)], ['V0\0']) AS plain,
    hasAll(CAST([toFixedString('V0', 3)] AS Array(LowCardinality(FixedString(3)))), ['V0\0']) AS lc;
