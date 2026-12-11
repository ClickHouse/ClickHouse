-- an inequality join compares an enum with a string by the enum value, like a filter

SELECT count() FROM values('k UInt8, e Enum8(''z'' = 1, ''a'' = 2)', (1, 'z')) AS l
INNER JOIN values('k UInt8, s String', (1, 'a')) AS r ON l.k <= r.k AND l.e < r.s;

SELECT count() FROM values('k UInt8, e Enum8(''z'' = 1, ''a'' = 2)', (1, 'z')) AS l
INNER JOIN values('k UInt8, s String', (1, 'a')) AS r ON l.k <= r.k AND l.e < r.s
SETTINGS join_algorithm = 'inequality,hash';

SELECT count() FROM values('k UInt8, s Nullable(String)', (1, 'z')) AS l
INNER JOIN values('k UInt8, e Nullable(Enum8(''z'' = 1, ''a'' = 2))', (1, 'a')) AS r ON l.k <= r.k AND l.s < r.e
SETTINGS join_algorithm = 'inequality,hash';
