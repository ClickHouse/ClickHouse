-- 128-, 256- and 512-bit integer arguments outside the 64-bit range behave like the nearest 64-bit value instead of wrapping around.

SELECT position('abcabc', 'b', toUInt128('18446744073709551618')), position('abcabc', 'b', 18446744073709551615);
SELECT position(materialize('abcabc'), 'b', materialize(toUInt128('18446744073709551618')));
SELECT position('abcabc', 'b', materialize(toUInt256('18446744073709551618')));
SELECT position(materialize('abcabc'), materialize('b'), toUInt128('18446744073709551618'));
SELECT position('abcabc', materialize('b'), toUInt128('18446744073709551618'));
SELECT position('abc', '', toUInt128('18446744073709551618')), position(materialize('abc'), '', materialize(toUInt128('18446744073709551618')));
SELECT position(materialize('abcabc'), 'b', toNullable(materialize(toUInt128('18446744073709551618'))));
SELECT positionCaseInsensitive('abcabc', 'B', toUInt128('18446744073709551618')), positionUTF8('абвабв', 'б', toUInt128('18446744073709551618')), positionCaseInsensitiveUTF8('абвабв', 'Б', toUInt128('18446744073709551618')), locate('b', 'abcabc', toUInt256('18446744073709551618'));
SELECT sum(position(CAST(if(number % 2 = 0, 'ab', 'bb') AS Enum8('ab' = 0, 'bb' = 1)), 'b', toUInt128('18446744073709551618'))) FROM numbers(8);
SELECT position('abcabc', 'b', toUInt128(3)), position('abcabc', 'b', toUInt256('18446744073709551615'));

SELECT countSubstrings('abcabc', 'b', toUInt128('18446744073709551618')), countSubstrings(materialize('abcabc'), 'b', toUInt128('18446744073709551618')), countSubstringsCaseInsensitive('abcabc', 'B', toUInt128('18446744073709551618')), countSubstringsCaseInsensitiveUTF8('абвабв', 'Б', toUInt128('18446744073709551618'));
SELECT countSubstrings('abcabc', 'b', toUInt128(3));

SELECT regexpPosition('abcabc', 'b', 1, toUInt128('18446744073709551618'));
SELECT regexpPosition('abcabc', 'b', toUInt128('18446744073709551618')), regexpPosition('abcabc', 'b', 18446744073709551615);
SELECT regexpPosition(materialize('abcabc'), 'b', materialize(toUInt256('18446744073709551618')));
SELECT regexpPosition('abcabc', 'b', toInt128(3), toInt256(1));
SELECT regexpPosition('abcabc', 'b', toInt128('-18446744073709551614')); -- { serverError BAD_ARGUMENTS }
SELECT regexpPosition('abcabc', 'b', 1, toInt256('-18446744073709551615')); -- { serverError BAD_ARGUMENTS }
SELECT regexpPosition('abcabc', 'b', 1, 1, toUInt128('18446744073709551617')); -- { serverError BAD_ARGUMENTS }
SELECT regexpPosition('abcabc', '(b)', 1, 1, 0, '', toUInt128('18446744073709551617')); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }

SELECT regexpExtract('abc', '(b)', toInt128('-18446744073709551615')); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT regexpExtract(materialize('abc'), '(b)', toUInt128('18446744073709551617')); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT regexpExtract(materialize('abc'), '(b)', materialize(toInt256('-18446744073709551615'))); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT regexpExtract('abc', '(b)', materialize(toUInt128('18446744073709551617'))); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT regexpExtract('abc', '(b)', toInt128(1));

SELECT compareSubstrings('abcdef', 'abcxyz', toUInt128('18446744073709551618'), 0, 3);
SELECT compareSubstrings('abcdef', 'abcxyz', 0, toUInt256('18446744073709551618'), 3);
SELECT compareSubstrings('abcdef', 'abcxyz', 0, 0, toUInt128('18446744073709551616'));
SELECT compareSubstrings('abcdef', 'abcxyz', 0, 0, toUInt128(3));

SELECT arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toUInt128('18446744073709551618'), 42) = arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], 8, 42);
SELECT arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt256('18446744073709551618'), 42) = arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], 8, 42);
SELECT arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt128('-18446744073709551614'), 42) = arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt64(-1), 42);
SELECT arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt128(-1), 42) = arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt64(-1), 42);

SELECT ngramSimHash('abcdef', toUInt128('18446744073709551618')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ngramMinHash('abcdef', 3, toUInt128('18446744073709551618')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT wordShingleMinHash('a b c d', toUInt256('18446744073709551618'), 3); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ngramSimHash('abcdef', toUInt128(3)) = ngramSimHash('abcdef', 3);

SELECT geoToMGRS(55.0, 37.0, toInt256('-18446744073709551614')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT geoToMGRS(55.0, 37.0, toUInt128('18446744073709551619')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT geoToMGRS(55.0, 37.0, materialize(toInt128('-18446744073709551614'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT geoToMGRS(55.0, 37.0, toInt128(2)) = geoToMGRS(55.0, 37.0, 2);

SELECT geoToUTM(55.0, 37.0, toUInt128('18446744073709551621')); -- { serverError BAD_ARGUMENTS }
SELECT geoToUTM(55.0, 37.0, toInt256('-18446744073709551611')); -- { serverError BAD_ARGUMENTS }
SELECT geoToUTM(55.0, 37.0, toInt128(40)) = geoToUTM(55.0, 37.0, 40);
SELECT UTMToGeo(500000, 4000000, toUInt128('18446744073709551649'), 1); -- { serverError BAD_ARGUMENTS }
SELECT UTMToGeo(500000, 4000000, 33, toUInt128('18446744073709551617')); -- { serverError BAD_ARGUMENTS }
SELECT UTMToGeo(500000, 4000000, toNullable(toInt128('-18446744073709551583')), 1); -- { serverError BAD_ARGUMENTS }
SELECT UTMToGeo(500000, 4000000, toInt128(33), toInt256(1)) = UTMToGeo(500000, 4000000, 33, 1);

SELECT position('abcabc', 'b', toUInt512('18446744073709551618')), arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], toInt512('18446744073709551618'), 42) = arrayPartialShuffle([1, 2, 3, 4, 5, 6, 7, 8], 8, 42);
SELECT regexpExtract('abc', '(b)', toInt512('-18446744073709551615')); -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT position('abcabc', 'b', toUInt512(3));

-- A value outside Int64 under a NULL row is not checked.
-- `plus` puts the value under the NULL row, as it runs on the nested values.
SELECT regexpExtract(materialize('abc'), '(b)', if(number = 0, NULL, toInt128(1)) + if(number = 0, toInt128('-18446744073709551616'), 0)) FROM numbers(2);
SELECT regexpExtract(materialize('abc'), '(b)', if(number = 0, NULL, toUInt64(1)) + if(number = 0, toUInt64(18446744073709551614), 0)) FROM numbers(2);
SELECT geoToMGRS(55.0, 37.0, if(number = 0, NULL, toInt128(2)) + if(number = 0, toInt128('-18446744073709551616'), 0)) FROM numbers(2);
SELECT isNull(geoToUTM(55.0, 37.0, if(number = 0, NULL, toInt128(40)) + if(number = 0, toInt128('-18446744073709551616'), 0))) FROM numbers(2);

-- An unused entry of a `LowCardinality` dictionary is not checked; a referenced one is.
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS t_lc_06186;
CREATE TABLE t_lc_06186 (x LowCardinality(Int128)) ENGINE = Memory;
INSERT INTO t_lc_06186 VALUES (1), ('-18446744073709551616');
SELECT regexpExtract('abc', '(b)', x) FROM t_lc_06186 WHERE x < 100 AND x >= 0;
SELECT geoToMGRS(55.0, 37.0, x) FROM t_lc_06186 WHERE x < 100 AND x >= 0;
SELECT regexpExtract('abc', '(b)', x) FROM t_lc_06186; -- { serverError INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE }
SELECT geoToMGRS(55.0, 37.0, x) FROM t_lc_06186; -- { serverError ARGUMENT_OUT_OF_BOUND }
DROP TABLE t_lc_06186;

SELECT generateRandomStructure(toUInt128('18446744073709551621')); -- { serverError BAD_ARGUMENTS }
SELECT generateRandomStructure(toUInt128(2), 42) = generateRandomStructure(2, 42);
