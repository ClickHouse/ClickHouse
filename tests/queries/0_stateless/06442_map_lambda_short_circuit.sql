SET short_circuit_function_evaluation = 'enable';

DROP TABLE IF EXISTS map_lambda_short_circuit;
CREATE TABLE map_lambda_short_circuit (id UInt8, m Map(String, UInt8)) ENGINE = Memory;
INSERT INTO map_lambda_short_circuit VALUES (1, {'a': 2}), (2, {'b': 0}), (3, {'c': 5});

-- The lambda must not divide by zero on the skipped row.
SELECT id,
    if(id != 2, mapApply((k, v) -> (k, intDiv(10, v)), m), map()),
    multiIf(id = 2, map(), mapFilter((k, v) -> intDiv(10, v) > 2, m)),
    if(id != 2, mapExists((k, v) -> intDiv(10, v) > 2, m), 0),
    if(id != 2, mapAll((k, v) -> intDiv(10, v) > 2, m), 0),
    if(id != 2, mapSort((k, v) -> intDiv(10, v), m), map())
FROM map_lambda_short_circuit ORDER BY id;

-- A selected row must still raise the error.
SELECT if(id = 2, mapApply((k, v) -> (k, intDiv(10, v)), m), map())
FROM map_lambda_short_circuit; -- { serverError ILLEGAL_DIVISION }

DROP TABLE map_lambda_short_circuit;
