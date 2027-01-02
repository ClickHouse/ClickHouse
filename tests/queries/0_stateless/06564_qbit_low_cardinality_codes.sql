SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS qbit_lc_codes;
CREATE TABLE qbit_lc_codes
(
    q QBit(Int8, 4),
    codes Array(LowCardinality(Int8)),
    plain Array(Int8)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO qbit_lc_codes VALUES ([1, 2, 3, 4], [1, 2, 3, 4], [1, 2, 3, 4]);

-- Dictionary encoding must not change how the reference codes are interpreted.
SELECT
    L2DistanceTransposedQuantized(q, codes, 8) = L2DistanceTransposedQuantized(q, plain, 8),
    cosineDistanceTransposedQuantized(q, codes, 8) = cosineDistanceTransposedQuantized(q, plain, 8),
    dotProductTransposedQuantized(q, codes, 8) = dotProductTransposedQuantized(q, plain, 8)
FROM qbit_lc_codes
SETTINGS optimize_qbit_distance_function_reads = 0;

SELECT
    L2DistanceTransposedQuantized(q, codes, 8) = L2DistanceTransposedQuantized(q, plain, 8),
    cosineDistanceTransposedQuantized(q, codes, 8) = cosineDistanceTransposedQuantized(q, plain, 8),
    dotProductTransposedQuantized(q, codes, 8) = dotProductTransposedQuantized(q, plain, 8)
FROM qbit_lc_codes
SETTINGS optimize_qbit_distance_function_reads = 1;

DROP TABLE qbit_lc_codes;
