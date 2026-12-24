-- { echo }

-- The difference of two UInt64 values is Int64 (#137926)
SELECT toTypeName(toUInt64(10) - toUInt64(3)), isPrime(toUInt64(10) - toUInt64(3)), isProbablePrime(toUInt64(10) - toUInt64(3));

-- Largest prime of each signed type (the maximum itself for Int8, Int32, Int128)
SELECT isPrime(toInt8(127)), isPrime(toInt16(32749)), isPrime(toInt32(2147483647)), isPrime(toInt64(9223372036854775783));
SELECT isProbablePrime(toInt8(127)), isProbablePrime(toInt64(9223372036854775783)),
       isProbablePrime(toInt128('170141183460469231731687303715884105727')),
       isProbablePrime(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819949'));
SELECT isProbablePrime(toInt128('170141183460469231731687303715884105727'), 5);

-- Composite type maxima
SELECT isPrime(toInt16(32767)), isPrime(toInt64(9223372036854775807)),
       isProbablePrime(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819967'));

-- Negative numbers, 0 and 1 are not prime, including the ones whose two's complement is a prime
SELECT isPrime(toInt8(-5)), isPrime(toInt16(-15)), isPrime(toInt32(-5)), isPrime(toInt64(-59));
SELECT isProbablePrime(toInt8(-5)), isProbablePrime(toInt64(-59)), isProbablePrime(toInt128(-159)), isProbablePrime(toInt256(-189));
SELECT isPrime(toInt8(-128)), isPrime(-7), isPrime(toInt64(-9223372036854775808)), isPrime(toInt32(0)), isPrime(toInt32(1)), isProbablePrime(-7);

-- A signed column agrees with its unsigned value and is 0 for negative values
SELECT countIf(isPrime(toInt64(number)) != isPrime(number)), countIf(isPrime(-toInt64(number)) != 0) FROM numbers(100000);
SELECT countIf(isProbablePrime(toInt32(number)) != isPrime(number)), countIf(isProbablePrime(toInt128(number)) != isPrime(number)) FROM numbers(100000);

-- Nullable and LowCardinality
SELECT isPrime(CAST(NULL AS Nullable(Int64))), isPrime(CAST(17 AS Nullable(Int32))), isPrime(CAST(-17 AS Nullable(Int32)));
SELECT isPrime(CAST(17 AS LowCardinality(Int32))), isPrime(CAST(-17 AS LowCardinality(Int32)))
SETTINGS allow_suspicious_low_cardinality_types = 1;

-- Wide types still go to isProbablePrime
SELECT isPrime(toInt128(17)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT isPrime(toInt256(17)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
