-- The offset and the length of `overlay` and `overlayUTF8` are read with IColumn::getInt(), which returns Int64.
-- A UInt64 value of 2^63 or more was read as a negative number: overlay('abc', 'X', 18446744073709551615)
-- replaced the first byte as if the offset counted from the end. It must be reported as out of range,
-- as `substring`, `left`, `right`, `bitSlice` and `substringIndex` do.
-- https://github.com/ClickHouse/ClickHouse/issues/139908

--- Controls: everything that fits Int64 behaves as before.
SELECT overlay('abc', 'X', 9223372036854775807), overlay('abcdef', 'X', 2, 9223372036854775807);
SELECT overlay('abc', 'X', toUInt64(2)), overlay('abcdef', 'XY', toUInt64(2), toUInt64(3));
SELECT overlay('abc', 'X', -1), overlay('abcdef', 'X', 2, -1);
SELECT overlayUTF8('абв', 'X', toUInt64(2)), overlayUTF8('абвгд', 'X', toUInt64(2), toUInt64(2));
SELECT overlay(materialize('abcdef'), 'X', materialize(toUInt64(3))), overlay(materialize('abcdef'), 'X', 2, materialize(toUInt64(3)));

--- A UInt64 argument of 2^63 or more is out of range for Int64.
SELECT overlay('abc', 'X', 9223372036854775808); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay('abc', 'X', 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay('abcdef', 'X', 2, 9223372036854775808); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay('abcdef', 'X', 2, 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(materialize('abcdef'), 'X', 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(materialize('abcdef'), 'X', 2, 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(materialize('abcdef'), 'X', materialize(toUInt64(18446744073709551615))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(materialize('abcdef'), 'X', 2, materialize(toUInt64(18446744073709551615))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay('abcdef', materialize('X'), 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(materialize('abcdef'), materialize('X'), 2, 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlayUTF8('абв', 'X', 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlayUTF8('абвгд', 'X', 2, 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(s, 'X', n) FROM (SELECT 'abcdef' AS s, arrayJoin([toUInt64(3), toUInt64(9223372036854775809)]) AS n); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlay(s, 'X', 2, n) FROM (SELECT 'abcdef' AS s, arrayJoin([toUInt64(3), toUInt64(9223372036854775809)]) AS n); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT overlayUTF8(s, 'X', n) FROM (SELECT 'абвгд' AS s, arrayJoin([toUInt64(3), toUInt64(9223372036854775809)]) AS n); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- Non-constant arguments that fit Int64 are unchanged.
SELECT overlay(s, 'X', n) FROM (SELECT 'abcdef' AS s, arrayJoin([toUInt64(3), toUInt64(10), toUInt64(9223372036854775807)]) AS n);

--- A NULL argument stays NULL even when the value under the NULL does not fit Int64.
SELECT overlay('abcdef', 'X', nullIf(n, toUInt64(18446744073709551615))) FROM (SELECT arrayJoin([toUInt64(3), toUInt64(18446744073709551615)]) AS n);
SELECT overlay('abcdef', 'X', 2, nullIf(m, toUInt64(18446744073709551615))) FROM (SELECT arrayJoin([toUInt64(3), toUInt64(18446744073709551615)]) AS m);
SELECT overlayUTF8('абвгд', 'X', nullIf(n, toUInt64(18446744073709551615))) FROM (SELECT arrayJoin([toUInt64(3), toUInt64(18446744073709551615)]) AS n);
-- The NULL comes from the string, and the out-of-range offset is in the same row.
SELECT overlay(nullIf(if(number = 0, '', 'abcdef'), ''), 'X', if(number = 0, toUInt64(18446744073709551615), toUInt64(3))) FROM numbers(2);
-- An out-of-range value that is not behind a NULL is still reported.
SELECT overlay('abcdef', 'X', nullIf(n, toUInt64(5))) FROM (SELECT arrayJoin([toUInt64(3), toUInt64(18446744073709551615)]) AS n); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

--- The dictionary of a `LowCardinality(UInt64)` argument keeps entries that no row references after a filter.
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS t_lc_06140;
CREATE TABLE t_lc_06140 (n LowCardinality(UInt64)) ENGINE = Memory;
INSERT INTO t_lc_06140 VALUES (3), (18446744073709551615);
SELECT overlay('abcdef', 'X', n) FROM t_lc_06140 WHERE n < 100;
SELECT overlay('abcdef', 'X', 2, n) FROM t_lc_06140 WHERE n < 100;
-- A value that is referenced is still reported.
SELECT overlay('abcdef', 'X', n) FROM t_lc_06140; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
DROP TABLE t_lc_06140;
