-- Any nonzero byte of the null map means NULL, not only 1.

-- Both rows of the column `a` have the null map byte 0x02, so the aggregate functions get no values and return NULL.
SELECT sum(a), avg(a), min(a), max(a), count(a)
FROM format(Native, 'a Nullable(UInt8), b UInt8',
    unhex('020201610f4e756c6c61626c652855496e74382902020b1601620555496e74380505'))
SETTINGS compile_aggregate_expressions = 0;
