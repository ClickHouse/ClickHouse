-- https://github.com/ClickHouse/ClickHouse/issues/138543
-- An element of a Tuple, Array or Map constant is converted with its own type, so an Enum becomes its name.

SET enable_analyzer = 1;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 0;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 1;

SELECT count() FROM values('s Tuple(String, String)', ('z', 'a'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)'), 'a') AND s = ('z', 'a');

SELECT count() FROM values('s Array(String)', ['z'])
WHERE s = [CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')] AND s = ['z'];

SELECT count() FROM values('s Map(String, String)', map('z', 'z'))
WHERE s = map('z', CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = map('z', 'z');

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('a', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z');

-- A Date32 element outside the DateTime range does not match a wrapped timestamp.
SELECT count() FROM values('a Array(DateTime(''UTC''))', [toDateTime(63104, 'UTC')])
WHERE a IN [[toDate32('2106-02-08')]];

-- A timestamp that is not a midnight is not equal to a Date, also inside a composite.
SELECT [toDate('2020-01-01')] IN [[toDateTime('2020-01-01 01:00:00', 'UTC')]];

-- A Bool element is normalized to 1 even when the source element is a UInt8.
SELECT toUInt8(t.1), t.1 = true FROM values('t Tuple(Bool, UInt16)', (toUInt8(2), toUInt8(1)));

-- A Nullable tuple inside an array keeps its Enum element hint.
SELECT count() FROM values('s Array(Tuple(String))', [tuple('z')])
WHERE s = [toNullable(tuple(CAST('z' AS Enum8('z' = 1))))] AND s = [tuple('z')]
SETTINGS optimize_redundant_comparisons = 0;
