-- A vector with no bit slices (`'BSI', 0, 0`) still keeps its explicit zeros, and
-- `numericIndexedVectorToMap` must return them like `numericIndexedVectorCardinality` counts them.

WITH (SELECT groupNumericIndexedVectorState('BSI', 0, 0)(1::UInt32, 0::Float64)) AS v
SELECT numericIndexedVectorCardinality(v), numericIndexedVectorToMap(v), numericIndexedVectorToMap(numericIndexedVectorPointwiseEqual(v, 0));

WITH (SELECT groupNumericIndexedVectorState('BSI', 0, 0)(number::UInt32, 0::Int32) FROM numbers(3)) AS v
SELECT numericIndexedVectorCardinality(v), numericIndexedVectorToMap(v);

WITH (SELECT groupNumericIndexedVectorState('BSI', 0, 0)(1::UInt32, 0::UInt8) WHERE 0) AS v
SELECT numericIndexedVectorCardinality(v), numericIndexedVectorToMap(v);
