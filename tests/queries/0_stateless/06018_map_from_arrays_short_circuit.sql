DROP TABLE IF EXISTS map_from_arrays_short_circuit;
CREATE TABLE map_from_arrays_short_circuit
(
    id UInt8,
    k Array(Nullable(String)),
    k_lc Array(LowCardinality(Nullable(String))),
    k_plain Array(String),
    v Array(UInt8)
)
ENGINE = Memory;

INSERT INTO map_from_arrays_short_circuit VALUES
    (1, ['a'], ['a'], ['a'], [1]),
    (2, [NULL], [NULL], ['b', 'c'], [2]),
    (3, ['d', 'e'], ['d', 'e'], ['d', 'e'], [3, 4]);

-- Ordinary short-circuit evaluation must skip invalid keys in unselected rows.
SELECT id, if(arrayAll(x -> isNotNull(x), k), mapFromArrays(k, v), map())
FROM map_from_arrays_short_circuit
ORDER BY id
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT id, if(arrayAll(x -> isNotNull(x), k_lc), mapFromArrays(k_lc, v), map())
FROM map_from_arrays_short_circuit
ORDER BY id
SETTINGS short_circuit_function_evaluation = 'enable';

-- A size mismatch can occur even when neither argument contains NULLs.
SELECT id, if(length(k_plain) = length(v), mapFromArrays(k_plain, v), map())
FROM map_from_arrays_short_circuit
ORDER BY id
SETTINGS short_circuit_function_evaluation = 'enable';

-- Invalid inputs must still throw when evaluated without a guard.
SELECT mapFromArrays(k, v) FROM map_from_arrays_short_circuit; -- { serverError BAD_ARGUMENTS }
SELECT mapFromArrays(k_lc, v) FROM map_from_arrays_short_circuit; -- { serverError BAD_ARGUMENTS }
SELECT mapFromArrays(k_plain, v) FROM map_from_arrays_short_circuit; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

DROP TABLE map_from_arrays_short_circuit;
