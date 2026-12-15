-- A non-default element selects the whole tuple, including its zero elements.
SELECT firstNonDefault(tuple(a, b), tuple(toUInt32(s), c)) AS result
FROM values('a UInt32, b UInt32, s String, c UInt32',
    (0, 1, 'unused', 2), (3, 0, 'unused', 4), (0, 0, '5', 6), (0, 0, '0', 0))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';

-- When the second argument resolves every remaining row, the third is never needed.
SELECT firstNonDefault(tuple(a), tuple(toUInt32(b)), tuple(toUInt32(c))) AS result
FROM values('a UInt32, b String, c String', (1, 'unused', 'unused'), (0, '2', 'unused'))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- The default of the last argument may differ from the result default after casting.
SELECT firstNonDefault(tuple(a), tuple(toUInt32(b))) AS result
FROM values('a Nullable(UInt32), b String', (0, 'unused'), (NULL, '0'), (NULL, '2'))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';
