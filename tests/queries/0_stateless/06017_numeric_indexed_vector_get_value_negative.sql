-- `numericIndexedVectorGetValue` must read a negative value back the same way `numericIndexedVectorToMap` does:
-- for floating-point types and for signed types stored in fewer than 64 bits.

SELECT 'float64', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2), numericIndexedVectorGetValue(v, 3)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, -1::Float64, 2::UInt32, 2.5::Float64)) AS v);
SELECT 'float32', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2), numericIndexedVectorGetValue(v, 3)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, -1.5::Float32, 2::UInt32, 2.5::Float32)) AS v);
SELECT 'int8', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2), numericIndexedVectorGetValue(v, 3)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, -1::Int8, 2::UInt32, 127::Int8)) AS v);
SELECT 'int64', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2), numericIndexedVectorGetValue(v, 3)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, -9223372036854775808::Int64, 2::UInt32, 9223372036854775807::Int64)) AS v);
SELECT 'uint64', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2), numericIndexedVectorGetValue(v, 3)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, 9223372036854775807::UInt64, 2::UInt32, 1::UInt64)) AS v);

SELECT 'int64 in 32 bits', numericIndexedVectorToMap(s), numericIndexedVectorGetValue(s, 1), numericIndexedVectorGetValue(s, 2), numericIndexedVectorGetValue(s, 3)
FROM (SELECT groupNumericIndexedVectorState('BSI', 32, 0)(k, v) AS s FROM values('k UInt32, v Int64', (1, -1), (2, 5)));
SELECT 'float64 in 28 bits', numericIndexedVectorToMap(s), numericIndexedVectorGetValue(s, 1), numericIndexedVectorGetValue(s, 2), numericIndexedVectorGetValue(s, 3)
FROM (SELECT groupNumericIndexedVectorState('BSI', 20, 8)(k, v) AS s FROM values('k UInt32, v Float64', (1, -2.5), (2, 5)));
SELECT 'float32 in 28 bits', numericIndexedVectorToMap(s), numericIndexedVectorGetValue(s, 1), numericIndexedVectorGetValue(s, 2), numericIndexedVectorGetValue(s, 3)
FROM (SELECT groupNumericIndexedVectorState('BSI', 20, 8)(k, v) AS s FROM values('k UInt32, v Float32', (1, -2.5), (2, 5)));

SELECT 'subtract', numericIndexedVectorToMap(v), numericIndexedVectorGetValue(v, 1), numericIndexedVectorGetValue(v, 2)
FROM (SELECT numericIndexedVectorPointwiseSubtract(
    numericIndexedVectorBuild(map(1::UInt32, 1.25::Float64, 2::UInt32, 3::Float64)),
    numericIndexedVectorBuild(map(1::UInt32, 4::Float64, 2::UInt32, 1::Float64))) AS v);

SELECT 'non-constant index', i, numericIndexedVectorGetValue(v, i)
FROM (SELECT numericIndexedVectorBuild(map(1::UInt32, -1::Float64, 2::UInt32, 2.5::Float64)) AS v, arrayJoin([1, 2, 3])::UInt32 AS i);

WITH
    (SELECT groupNumericIndexedVectorState('BSI', 33, 1)(1::UInt32, 2147483648::Float64)) AS source,
    CAST(CAST(source AS String) AS AggregateFunction(groupNumericIndexedVector, UInt32, Int32)) AS v
SELECT numericIndexedVectorGetValue(v, 1); -- { serverError BAD_ARGUMENTS }

WITH
    (SELECT groupNumericIndexedVectorState('BSI', 33, 1)(1::UInt32, 1.5::Float64)) AS source,
    CAST(CAST(source AS String) AS AggregateFunction(groupNumericIndexedVector, UInt32, UInt32)) AS v
SELECT numericIndexedVectorGetValue(v, 1); -- { serverError BAD_ARGUMENTS }
