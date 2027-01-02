-- `if` produced different results for `FixedString` operands depending on whether the
-- condition was constant: the const-condition fast path goes through `castColumn`, which
-- trims `FixedString` trailing NUL padding when converting to `String`, while the
-- non-const path copies raw bytes through `FixedStringSource`/`StringSink` and keeps
-- the padding. `ifNull`/`nullIf` rewrite to `if` and inherited the same bug.

SET session_timezone = 'UTC';

-- ifNull: constness of the first argument flipped trimming.
SELECT length(ifNull(CAST(toFixedString('xkE', 100) AS Nullable(FixedString(100))), materialize(CAST('fallback' AS String))));
SELECT length(ifNull(materialize(CAST(toFixedString('xkE', 100) AS Nullable(FixedString(100)))), materialize(CAST('fallback' AS String))));
SELECT ifNull(materialize(CAST(toFixedString('xkE', 100) AS Nullable(FixedString(100)))), materialize(CAST('fallback' AS String)));

-- ifNull where the alternative is a `FixedString`. The first arg is non-null, but
-- the materialization mismatch still bit through the rewrite to `if`.
SELECT length(ifNull(CAST(toFixedString('xkE', 8) AS Nullable(FixedString(8))), materialize(CAST(toFixedString('alt', 16) AS FixedString(16)))));
SELECT length(ifNull(materialize(CAST(toFixedString('xkE', 8) AS Nullable(FixedString(8)))), materialize(CAST(toFixedString('alt', 16) AS FixedString(16)))));

-- if(cond, FixedString, LowCardinality(Nullable(String))): result type is Nullable(String).
SELECT length(if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('', 28) AS FixedString(28))), materialize(CAST('60' AS LowCardinality(Nullable(String))))));
SELECT length(if(CAST(1 AS UInt8), materialize(CAST(toFixedString('', 28) AS FixedString(28))), materialize(CAST('60' AS LowCardinality(Nullable(String))))));
SELECT if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('', 28) AS FixedString(28))), materialize(CAST('60' AS LowCardinality(Nullable(String)))));

-- if where then is materialized FixedString and else is a regular String.
SELECT length(if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('abc', 16) AS FixedString(16))), materialize(CAST('zz' AS String))));
SELECT length(if(materialize(CAST(0 AS UInt8)), materialize(CAST(toFixedString('abc', 16) AS FixedString(16))), materialize(CAST('zz' AS String))));

-- if with both branches FixedString of different N. Result is `String`.
SELECT length(if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('x', 5) AS FixedString(5))), materialize(CAST(toFixedString('y', 9) AS FixedString(9)))));
SELECT length(if(materialize(CAST(0 AS UInt8)), materialize(CAST(toFixedString('x', 5) AS FixedString(5))), materialize(CAST(toFixedString('y', 9) AS FixedString(9)))));

-- if with both branches FixedString of the same N. Result is `FixedString(N)` and trailing
-- NULs must be preserved (no trimming).
SELECT length(if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('abc', 5) AS FixedString(5))), materialize(CAST(toFixedString('xy', 5) AS FixedString(5)))));

-- nullIf: this case is already covered by the comparison-side fix, but check it stays
-- consistent end-to-end.
SELECT isNull(nullIf(materialize(CAST('' AS String)), CAST(toFixedString('', 135) AS FixedString(135))));
SELECT isNull(nullIf(materialize(CAST('' AS String)), materialize(CAST(toFixedString('', 135) AS FixedString(135)))));

-- `executeForNullThenElse`: when one branch is `NULL` and the other is `FixedString`,
-- the const-condition path returns the FixedString directly (preserved) but the
-- materialized-condition path used `castColumn` which trimmed.
SELECT length(if(CAST(0 AS UInt8), CAST(NULL AS Nullable(String)), materialize(CAST(toFixedString('abc', 10) AS FixedString(10)))));
SELECT length(if(materialize(CAST(0 AS UInt8)), CAST(NULL AS Nullable(String)), materialize(CAST(toFixedString('abc', 10) AS FixedString(10)))));
SELECT length(if(CAST(1 AS UInt8), materialize(CAST(toFixedString('abc', 10) AS FixedString(10))), CAST(NULL AS Nullable(String))));
SELECT length(if(materialize(CAST(1 AS UInt8)), materialize(CAST(toFixedString('abc', 10) AS FixedString(10))), CAST(NULL AS Nullable(String))));

-- `getConstantResultForNonConstArguments`: with a constant condition and a constant
-- `FixedString` branch the result was folded through `castColumn` at DAG-build time,
-- which trimmed the padding; the materialized-condition runtime path preserves it.
SELECT length(if(CAST(1 AS UInt8), CAST(toFixedString('abc', 10) AS FixedString(10)), materialize(CAST('zz' AS String))));
SELECT length(if(materialize(CAST(1 AS UInt8)), CAST(toFixedString('abc', 10) AS FixedString(10)), materialize(CAST('zz' AS String))));
SELECT length(if(CAST(0 AS UInt8), materialize(CAST('zz' AS String)), CAST(toFixedString('abc', 10) AS FixedString(10))));
SELECT length(if(materialize(CAST(0 AS UInt8)), materialize(CAST('zz' AS String)), CAST(toFixedString('abc', 10) AS FixedString(10))));

-- `getConstantResultForNonConstArguments` gets the arguments with `LowCardinality`, `executeImpl` without it.
SELECT hex(if(2, toLowCardinality(toFixedString('a', 5)), materialize('b')));
SELECT hex(if(materialize(2), toLowCardinality(toFixedString('a', 5)), materialize('b')));
SELECT hex(if(0, materialize('b'), toLowCardinality(toFixedString('a', 5))));
SELECT hex(if(materialize(0), materialize('b'), toLowCardinality(toFixedString('a', 5))));
SELECT hex(x), toTypeName(x) FROM (SELECT if(1, CAST(toFixedString('a', 5) AS LowCardinality(Nullable(FixedString(5)))), materialize('b')) AS x);
SELECT hex(if(materialize(1), CAST(toFixedString('a', 5) AS LowCardinality(Nullable(FixedString(5)))), materialize('b')));
SELECT hex(if(1, toLowCardinality(toFixedString('a', 5)), materialize(CAST('b' AS Nullable(String)))));
SELECT hex(if(1, toLowCardinality(toFixedString('a', 5)), materialize(toLowCardinality('b'))));
SELECT dynamicType(if(1, toLowCardinality(toFixedString('a', 5)), materialize('b'::Dynamic)));
SELECT dynamicType(if(materialize(1), toLowCardinality(toFixedString('a', 5)), materialize('b'::Dynamic)));
SELECT toTypeName(x), hex(variantElement(x, 'Array(FixedString(5))')[1]) FROM (SELECT if(1, [toLowCardinality(toFixedString('a', 5))], materialize('b')) AS x) SETTINGS use_variant_as_common_type = 1;
SELECT toTypeName(x), hex(variantElement(x, 'Array(FixedString(5))')[1]) FROM (SELECT if(materialize(1), [toLowCardinality(toFixedString('a', 5))], materialize('b')) AS x) SETTINGS use_variant_as_common_type = 1;

-- An `Enum` in the other branch: the result is `String`, and the generic implementation runs.
SELECT hex(if(0, CAST('a', 'Enum8(\'a\' = 1)'), toFixedString('b', 5))), hex(if(materialize(0), CAST('a', 'Enum8(\'a\' = 1)'), toFixedString('b', 5)));
SELECT hex(if(1, toFixedString('b', 5), CAST('a', 'Enum16(\'a\' = 1000)'))), hex(if(materialize(1), toFixedString('b', 5), CAST('a', 'Enum16(\'a\' = 1000)')));
SELECT number, hex(if(number % 2, materialize(toFixedString('b', 5)), CAST(materialize('a'), 'Enum8(\'a\' = 1)'))) FROM numbers(2) ORDER BY number;
SELECT hex(if(1, CAST(toFixedString('b', 5) AS Nullable(FixedString(5))), CAST('a', 'Enum8(\'a\' = 1)'))), hex(if(materialize(1), CAST(toFixedString('b', 5) AS Nullable(FixedString(5))), CAST('a', 'Enum8(\'a\' = 1)')));
SELECT hex(if(1, toLowCardinality(toFixedString('b', 5)), CAST('a', 'Enum8(\'a\' = 1)'))), hex(if(materialize(1), toLowCardinality(toFixedString('b', 5)), CAST('a', 'Enum8(\'a\' = 1)')));
SELECT hex(ifNull(materialize(CAST(toFixedString('b', 5) AS Nullable(FixedString(5)))), CAST('a', 'Enum8(\'a\' = 1)')));
SELECT hex(coalesce(materialize(CAST(toFixedString('b', 5) AS Nullable(FixedString(5)))), CAST('a', 'Enum8(\'a\' = 1)')));
SELECT hex(if(0, CAST('a', 'Nullable(Enum8(\'a\' = 1))'), toFixedString('b', 5))), hex(if(materialize(0), CAST('a', 'Nullable(Enum8(\'a\' = 1))'), toFixedString('b', 5)));

-- The elements of a `Tuple`: a constant condition casts the whole `Tuple`, a non-constant one selects each element.
SELECT hex(tupleElement(if(1, tuple(toFixedString('a', 5)), materialize(tuple('b'))), 1)), hex(tupleElement(if(materialize(1), tuple(toFixedString('a', 5)), materialize(tuple('b'))), 1));
SELECT hex(tupleElement(if(1, tuple(toLowCardinality(toFixedString('a', 5))), materialize(tuple('b'))), 1)), hex(tupleElement(if(materialize(1), tuple(toLowCardinality(toFixedString('a', 5))), materialize(tuple('b'))), 1));
SELECT hex(tupleElement(if(1, tuple(toFixedString('b', 5)), tuple(CAST('a', 'Enum8(\'a\' = 1)'))), 1)), hex(tupleElement(if(materialize(1), tuple(toFixedString('b', 5)), tuple(CAST('a', 'Enum8(\'a\' = 1)'))), 1));
SELECT hex(tupleElement(if(0, tuple(CAST('a', 'Enum8(\'a\' = 1)')), tuple(toFixedString('b', 5))), 1)), hex(tupleElement(if(materialize(0), tuple(CAST('a', 'Enum8(\'a\' = 1)')), tuple(toFixedString('b', 5))), 1));
SELECT hex(if(1, tuple(1, tuple(toFixedString('a', 5))), tuple(2, tuple('b'))).2.1), hex(if(materialize(1), tuple(1, tuple(toFixedString('a', 5))), tuple(2, tuple('b'))).2.1);
SELECT hex(tupleElement(if(1, tuple(CAST('a', 'Nullable(FixedString(5))')), tuple('b')), 1)), hex(tupleElement(if(materialize(1), tuple(CAST('a', 'Nullable(FixedString(5))')), tuple('b')), 1));
SELECT hex(c.x), hex(m.x), toTypeName(c), toTypeName(m) FROM (SELECT if(1, CAST(tuple('a'), 'Tuple(x FixedString(5))'), CAST(tuple('b'), 'Tuple(x String)')) AS c, if(materialize(1), CAST(tuple('a'), 'Tuple(x FixedString(5))'), CAST(tuple('b'), 'Tuple(x String)')) AS m);
SELECT hex(tupleElement(if(1, materialize(tuple(toFixedString('a', 5))), tuple('b')), 1)), hex(tupleElement(if(materialize(1), materialize(tuple(toFixedString('a', 5))), tuple('b')), 1)) FROM numbers(2);
SELECT hex(tupleElement(if(1, tuple(toFixedString('a', 5)), CAST(NULL, 'Nullable(Tuple(String))')), 1)), hex(tupleElement(if(materialize(1), tuple(toFixedString('a', 5)), CAST(NULL, 'Nullable(Tuple(String))')), 1)) SETTINGS enable_nullable_tuple_type = 1;
SELECT number, hex(tupleElement(if(1, t, tuple('b', 'b')), 1)), hex(tupleElement(if(materialize(1), t, tuple('b', 'b')), 1)), tupleElement(if(1, t, tuple('b', 'b')), 2) FROM (SELECT number, if(number = 0, CAST(tuple('a', 'a'), 'Nullable(Tuple(FixedString(5), Enum8(\'a\' = 1)))'), NULL) AS t FROM numbers(2)) ORDER BY number SETTINGS enable_nullable_tuple_type = 1;
