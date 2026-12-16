-- The default of `FixedArray(N, T)` is N defaults of `T`, so an all-default value is skipped by `firstNonDefault`.

WITH [0, 0]::FixedArray(2, UInt8) AS a, [1, 2]::FixedArray(2, UInt8) AS b
SELECT defaultValueOfArgumentType(a), firstNonDefault(a, b), toTypeName(firstNonDefault(a, b));

SELECT firstNonDefault(materialize([0, 0]::FixedArray(2, UInt8)), materialize([1, 2]::FixedArray(2, UInt8)));
SELECT firstNonDefault([0, 0]::FixedArray(2, UInt8), [0, 0]::FixedArray(2, UInt8));

SELECT number, firstNonDefault([number % 2, 0]::FixedArray(2, UInt64), [7, 8]::FixedArray(2, UInt64)) FROM numbers(4);

-- Elements with a non-trivial default: the smallest value of an `Enum`, here 'a'.
SELECT firstNonDefault(
    CAST(['a', 'a'], 'FixedArray(2, Enum8(\'b\' = 2, \'a\' = 1))'),
    CAST(['b', 'a'], 'FixedArray(2, Enum8(\'b\' = 2, \'a\' = 1))'));
SELECT firstNonDefault(
    materialize(CAST(['a', 'b'], 'FixedArray(2, Enum8(\'b\' = 2, \'a\' = 1))')),
    CAST(['b', 'b'], 'FixedArray(2, Enum8(\'b\' = 2, \'a\' = 1))'));
