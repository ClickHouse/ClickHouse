DROP TABLE IF EXISTS t_mutated_quantized;
SET enable_quantized_codec = 1;
CREATE TABLE t_mutated_quantized
(
    id UInt8,
    vec Array(Float32) CODEC(Quantized('int8', 8))
) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES t_mutated_quantized;
INSERT INTO t_mutated_quantized VALUES
    (1, [1,0,0,0,0,0,0,0]),
    (2, [0,1,2,3,4,5,6,7]);
ALTER TABLE t_mutated_quantized UPDATE vec = [0,1,2,3,4,5,6,7]
    WHERE id = 1 SETTINGS mutations_sync = 0;
SELECT uniqExact(vec), uniqExact(vec.quantized)
FROM t_mutated_quantized SETTINGS apply_mutations_on_fly = 1;
DROP TABLE t_mutated_quantized;
