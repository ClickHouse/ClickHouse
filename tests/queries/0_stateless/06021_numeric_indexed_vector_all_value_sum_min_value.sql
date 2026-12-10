-- The minimum value of the type has only the sign bit set, and its magnitude was summed over the
-- bits below the sign bit, so it contributed zero to the sum.

WITH numericIndexedVectorBuild(map(1::UInt32, -128::Int8)) AS v
SELECT 'Int8', numericIndexedVectorToMap(v), numericIndexedVectorAllValueSum(v);

WITH numericIndexedVectorBuild(map(1::UInt32, -32768::Int16)) AS v
SELECT 'Int16', numericIndexedVectorToMap(v), numericIndexedVectorAllValueSum(v);

WITH numericIndexedVectorBuild(map(1::UInt32, toInt32(-2147483648))) AS v
SELECT 'Int32', numericIndexedVectorToMap(v), numericIndexedVectorAllValueSum(v);

WITH numericIndexedVectorBuild(map(1::UInt32, toInt64(-9223372036854775808))) AS v
SELECT 'Int64', numericIndexedVectorToMap(v), numericIndexedVectorAllValueSum(v);

WITH numericIndexedVectorBuild(map(1::UInt32, -128::Int8, 2::UInt32, 5::Int8, 3::UInt32, -3::Int8, 4::UInt32, 127::Int8)) AS v
SELECT 'Int8 mixed', numericIndexedVectorToMap(v), numericIndexedVectorAllValueSum(v);

SELECT 'groupNumericIndexedVector Int8', groupNumericIndexedVector(k, v) FROM VALUES('k UInt32, v Int8', (1, -128), (2, 1), (3, -128));

SELECT 'groupNumericIndexedVector Float64', groupNumericIndexedVector(k, v) FROM VALUES('k UInt32, v Float64', (1, -549755813888), (2, 1.5));

SELECT 'groupNumericIndexedVector Float64 with 4 integer and 3 fraction bits', groupNumericIndexedVector('BSI', 4, 3)(k, v) FROM VALUES('k UInt32, v Float64', (1, -8), (2, 0.125));

SELECT 'groupNumericIndexedVector Float64 with 1 integer bit', groupNumericIndexedVector('BSI', 1, 0)(k, v) FROM VALUES('k UInt32, v Float64', (1, -1), (2, -1));

SELECT 'groupNumericIndexedVector Float64 with 1 fraction bit', groupNumericIndexedVector('BSI', 0, 1)(k, v) FROM VALUES('k UInt32, v Float64', (1, -0.5));

SELECT 'groupNumericIndexedVector GROUP BY', g, groupNumericIndexedVector(k, v) FROM VALUES('g UInt8, k UInt32, v Int16', (1, 1, -32768), (1, 2, -1), (2, 1, -32767), (2, 2, 32767)) GROUP BY g ORDER BY g;

-- Subtracting wraps around to the minimum value.
WITH numericIndexedVectorBuild(map(1::UInt32, -100::Int8)) AS v
SELECT 'wrapped around', numericIndexedVectorToMap(numericIndexedVectorPointwiseSubtract(v, 28)), numericIndexedVectorAllValueSum(numericIndexedVectorPointwiseSubtract(v, 28));
