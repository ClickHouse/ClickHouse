SELECT x IN (s), x NOT IN (s)
FROM values('x Tuple(Tuple(), Int32), s String', (((), 1), '((),1)'))
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;

SELECT x IN (materialize(s)), x NOT IN (materialize(s))
FROM values('x Tuple(Tuple(), Int32), s String', (((), 1), '((),1)'))
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;

SELECT x IN (materialize(x)), x NOT IN (materialize(x))
FROM (SELECT tuple() AS x FROM numbers(1))
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;

SELECT count()
FROM values('x Tuple(Tuple(), Int32), s String', (((), 1), '((),1)'))
WHERE x IN (s)
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;
