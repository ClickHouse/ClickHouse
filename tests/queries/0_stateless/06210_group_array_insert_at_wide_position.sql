-- groupArrayInsertAt must not truncate a UInt128 / UInt256 / UInt512 position or size to its low 64 bits.
SELECT groupArrayInsertAt('a', toUInt128('18446744073709551616')); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('a', toUInt256('340282366920938463463374607431768211457')); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('a', toUInt512('18446744073709551618')); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('a', toNullable(toUInt256('18446744073709551616'))); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('-', 3)('a', toUInt128('18446744073709551617'));
SELECT groupArrayInsertAt('-', 2)(toString(number), toUInt128(number) * toUInt128('18446744073709551616') + number) FROM numbers(2);
SELECT groupArrayInsertAt('-')('a', toUInt512(2));
SELECT groupArrayInsertAt('a', toUInt128(16777215)); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('-', toUInt128('18446744073709551619'))('a', 0); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT groupArrayInsertAt('-', toUInt128(3))('a', 1);
