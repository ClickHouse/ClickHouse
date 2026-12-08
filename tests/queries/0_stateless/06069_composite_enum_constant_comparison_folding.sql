-- https://github.com/ClickHouse/ClickHouse/issues/138543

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
