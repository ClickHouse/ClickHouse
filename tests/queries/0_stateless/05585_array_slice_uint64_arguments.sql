-- arraySlice reads its integer arguments with getInt(), so a UInt64 value of 2^63 or more used to
-- turn negative and trigger the "count from the end" semantics instead of being reported.

SELECT arraySlice([1, 2, 3], 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], 18446744073709551615, 1); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], 1, 18446744073709551615); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- A non-constant argument reaches the same guard.
SELECT arraySlice(materialize([1, 2, 3]), materialize(toUInt64(18446744073709551615))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- `arraySlice` handles NULLs itself, so a `Nullable` argument is checked too, ignoring the value under a NULL.
SELECT arraySlice([1, 2, 3], toNullable(toUInt64(18446744073709551615))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], nullIf(materialize(toUInt64(18446744073709551615)), 18446744073709551615));
SELECT arraySlice([1, 2, 3], 1, nullIf(materialize(toUInt64(18446744073709551615)), 18446744073709551615));

-- In-range behaviour is unchanged, including the negative-argument meanings.
SELECT arraySlice([1, 2, 3], 2);
SELECT arraySlice([1, 2, 3], -1);
SELECT arraySlice([1, 2, 3], 1, -1);
SELECT arraySlice([1, 2, 3], toNullable(toUInt64(2)));

-- `getInt` narrows the wider integers too, which `arraySlice` accepts: they are checked against the `Int64` range.
SELECT arraySlice([1, 2, 3], toUInt128('18446744073709551615')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], 1, toUInt128('18446744073709551615')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], toUInt128('18446744073709551617')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], toInt256('-18446744073709551615')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], materialize(toInt128('18446744073709551615'))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], 1, materialize(toUInt256('18446744073709551615'))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], toNullable(toUInt128('18446744073709551615'))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], nullIf(materialize(toUInt128('18446744073709551615')), toUInt128('18446744073709551615')));
SELECT arraySlice([1, 2, 3], 1, nullIf(materialize(toInt256('-18446744073709551615')), toInt256('-18446744073709551615')));
SELECT arraySlice([1, 2, 3], toInt128(-1));
SELECT arraySlice([1, 2, 3], 1, toInt256(-1));
SELECT arraySlice([1, 2, 3], materialize(toInt128(-2)), materialize(toUInt256(1)));
SELECT arraySlice([1, 2, 3], toUInt128('9223372036854775807'));
SELECT arraySlice([1, 2, 3], toInt128('-9223372036854775808'));
SELECT arraySlice([1, 2, 3], toUInt512('18446744073709551617')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], 2, materialize(toInt512('-340282366920938463463374607431768211457'))); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arraySlice([1, 2, 3], nullIf(materialize(toUInt512('18446744073709551617')), toUInt512('18446744073709551617')));
SELECT arraySlice([1, 2, 3], toInt512(-1));
SELECT arraySlice([1, 2, 3], 1, materialize(toUInt512(2)));

-- `arrayResize` checks its size with the same helper, so a wide size outside the `Int64` range is reported too.
SELECT arrayResize([1], toUInt128('18446744073709551617')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arrayResize([1], toInt128('-18446744073709551615')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arrayResize([1], toUInt512('18446744073709551617')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arrayResize([1], toUInt128(2));
SELECT arrayResize([1], toInt256(-2));
