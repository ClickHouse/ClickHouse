SET in_null_as_unknown = 1;

SELECT x IN (nan, NULL), x IN (nan, 1., 2., NULL),
    x NOT IN (nan, 1., 2., NULL)
FROM values('x Float64', nan);

SELECT x IN (nan), x IN (nan, 1., 2.), x NOT IN (nan, 1., 2.)
FROM values('x Float64', nan);

SELECT x IN (toFloat32(nan)),
    x IN (toFloat32(nan), toFloat32(1), toFloat32(2)),
    x NOT IN (toFloat32(nan), toFloat32(1), toFloat32(2))
FROM values('x Float32', nan);

SELECT x IN (nan, 1., 2., NULL)
FROM values('x Float64', nan)
SETTINGS optimize_min_equality_disjunction_chain_length = 1000;
