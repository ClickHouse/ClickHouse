SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Nullable(Decimal(18,0)), x Int512', (1,1))
SETTINGS transform_null_in = 1, allow_lossy_numeric_supertype = 0;

SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Decimal(18,0), x UInt512', (1,1))
SETTINGS allow_lossy_numeric_supertype = 1;

SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Decimal(153,0), x Int512', (1,1))
SETTINGS allow_lossy_numeric_supertype = 1;

SELECT d IN (materialize(x)), d NOT IN (materialize(x))
FROM values('d Decimal(18,0), x Int512', (1,2))
SETTINGS allow_lossy_numeric_supertype = 1;
