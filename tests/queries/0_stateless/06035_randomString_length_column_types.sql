-- The lengths of `randomString` come from a column of every numeric type: the function reads the columns of
-- the native integer types directly, and the other ones through `IColumn::getUInt`. Both give the same lengths.

SELECT 'UInt8', sum(length(randomString(toUInt8(number % 200)))), max(length(randomString(toUInt8(number % 200)))) FROM numbers(1000);
SELECT 'UInt16', sum(length(randomString(toUInt16(number % 3000)))), max(length(randomString(toUInt16(number % 3000)))) FROM numbers(6000);
SELECT 'UInt32', sum(length(randomString(toUInt32(number % 70000)))), max(length(randomString(toUInt32(number * 7 % 70000)))) FROM numbers(10000);
SELECT 'UInt64', sum(length(randomString(number % 70000))), max(length(randomString(number * 7 % 70000))) FROM numbers(10000);
SELECT 'Int8', sum(length(randomString(toInt8(number % 128)))), max(length(randomString(toInt8(number % 128)))) FROM numbers(1000);
SELECT 'Int16', sum(length(randomString(toInt16(number % 3000)))), max(length(randomString(toInt16(number % 3000)))) FROM numbers(6000);
SELECT 'Int32', sum(length(randomString(toInt32(number % 70000)))), max(length(randomString(toInt32(number * 7 % 70000)))) FROM numbers(10000);
SELECT 'Int64', sum(length(randomString(toInt64(number % 70000)))), max(length(randomString(toInt64(number * 7 % 70000)))) FROM numbers(10000);
SELECT 'UInt128', sum(length(randomString(toUInt128(number % 1000)))) FROM numbers(2000);
SELECT 'Int256', sum(length(randomString(toInt256(number % 1000)))) FROM numbers(2000);
SELECT 'Float32', sum(length(randomString(toFloat32(number % 1000) + 0.5))) FROM numbers(2000);
SELECT 'Float64', sum(length(randomString(toFloat64(number % 1000) + 0.5))) FROM numbers(2000);

SELECT 'constant', sum(length(randomString(7))), sum(length(randomString(materialize(7)))), sum(length(randomString(materialize(toInt16(7))))) FROM numbers(1000);
SELECT 'zero', sum(length(randomString(materialize(toUInt8(0))))), sum(length(randomString(toInt64(number * 0)))) FROM numbers(1000);
SELECT 'no rows', count(), sum(length(randomString(toUInt8(number)))) FROM numbers(0);
SELECT 'small blocks', sum(length(randomString(toUInt8(number % 10)))) FROM numbers(10000) SETTINGS max_block_size = 7;
SELECT 'Nullable', sum(length(randomString(toNullable(toUInt8(number % 10))))), countIf(randomString(if(number % 3 = 0, NULL, toUInt8(number % 10))) IS NULL) FROM numbers(1000);
SELECT 'LowCardinality', sum(length(randomString(toLowCardinality(toUInt16(number % 10))))) FROM numbers(1000);
SELECT 'second argument', sum(length(randomString(toUInt8(number % 10), number))) FROM numbers(1000);

-- A negative length is a too large one, as before.
SELECT length(randomString(toInt8(toInt64(number) - 5))) FROM numbers(10); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(toInt16(toInt64(number) - 5))) FROM numbers(10); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(toInt32(toInt64(number) - 5))) FROM numbers(10); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(toInt64(number) - 5)) FROM numbers(10); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(toInt128(toInt64(number) - 5))) FROM numbers(10); -- { serverError TOO_LARGE_STRING_SIZE }

-- The limit is 2^30 bytes for one string.
SELECT length(randomString(toUInt32(number * 1073741825))) FROM numbers(3); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(number * 1073741825)) FROM numbers(3); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(randomString(toInt64(number * 4611686018427387904))) FROM numbers(3); -- { serverError TOO_LARGE_STRING_SIZE }
