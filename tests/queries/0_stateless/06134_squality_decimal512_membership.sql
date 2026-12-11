SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Nullable(Decimal(153,0)), x Int128', (1,1))
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;

SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Decimal(153,0), x Float64', (1,1))
SETTINGS allow_lossy_numeric_supertype = 1;

SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Decimal(153,100), x Float64', (1,1))
SETTINGS allow_lossy_numeric_supertype = 1;
