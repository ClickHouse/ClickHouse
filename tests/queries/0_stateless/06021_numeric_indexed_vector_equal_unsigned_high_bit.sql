-- numericIndexedVectorPointwiseEqual must match unsigned values whose highest stored bit is set.

WITH numericIndexedVectorBuild(map(1::UInt32, 128::UInt8)) AS v
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 128)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseNotEqual(v, 128)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseLessEqual(v, 128)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseGreaterEqual(v, 128));

WITH numericIndexedVectorBuild(map(1::UInt8, 128::UInt8, 2::UInt8, 127::UInt8, 3::UInt8, 255::UInt8, 4::UInt8, 0::UInt8)) AS v
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 128)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 127)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 255));

WITH numericIndexedVectorBuild(map(1::UInt32, 32768::UInt16)) AS v
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 32768));

WITH numericIndexedVectorBuild(map(1::UInt32, 2147483648::UInt32)) AS v
SELECT numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 2147483648));

-- A value that wrapped around in the unsigned vector.
WITH numericIndexedVectorPointwiseSubtract(numericIndexedVectorBuild(map(1::UInt32, 1::UInt8)), 2) AS v
SELECT numericIndexedVectorToMap(v), numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 255));

-- Fewer bits than the type: the bits above the stored ones must be zero.
WITH (SELECT groupNumericIndexedVectorState('BSI', 8, 0)(idx, val) FROM values('idx UInt32, val UInt32', (1, 200), (2, 300))) AS v
SELECT
    numericIndexedVectorToMap(v),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 200)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 44)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 300));

-- Values that fit the declared bits: the bits above the stored ones must be zero.
WITH (SELECT groupNumericIndexedVectorState('BSI', 8, 0)(idx, val) FROM values('idx UInt32, val UInt32', (1, 200), (2, 44))) AS v
SELECT
    numericIndexedVectorToMap(v),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 44)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 300)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 456)),
    JSONExtractUInt(numericIndexedVectorShortDebugString(v), 'integer_bit_num');

-- Signed values are not changed.
WITH numericIndexedVectorBuild(map(1::UInt32, toInt8(-128), 2::UInt32, toInt8(127))) AS v
SELECT
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, -128)),
    numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 127));
