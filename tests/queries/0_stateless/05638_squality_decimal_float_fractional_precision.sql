SET allow_lossy_numeric_supertype = 1;

SELECT d IN (materialize(x), toFloat64(999)), d NOT IN (materialize(x), toFloat64(999))
FROM VALUES('d Decimal(38, 23), x Float64', ('0.1', 0.1));

SELECT d IN (materialize(x), toFloat64(999)), d NOT IN (materialize(x), toFloat64(999))
FROM (SELECT toDecimal128(0.125, 23) AS d, toFloat64(0.125) AS x);

SELECT d IN (materialize(x), toFloat64(999)), d NOT IN (materialize(x), toFloat64(999))
FROM VALUES('d Decimal(38, 23), x Float64', (1, 1));

SELECT count() FROM VALUES('d Decimal(38, 23), x Float64', ('0.1', 0.1))
WHERE d IN (materialize(x), toFloat64(999));
