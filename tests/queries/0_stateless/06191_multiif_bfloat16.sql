-- multiIf and CASE with BFloat16 branches use the columnar implementation, like Float32 and Float64.

SELECT toTypeName(multiIf(number = 0, toBFloat16(1), number = 1, toBFloat16(2), toBFloat16(3))) FROM numbers(1);
SELECT multiIf(number = 0, toBFloat16(1), number = 1, toBFloat16(2), toBFloat16(3)) FROM numbers(3);
SELECT CASE WHEN number = 0 THEN toBFloat16(1) WHEN number = 1 THEN toBFloat16(2) ELSE toBFloat16(3) END FROM numbers(3);

-- Non-constant branches and special values.
SELECT multiIf(number % 3 = 0, toBFloat16(number), number % 3 = 1, toBFloat16(-0.), toBFloat16(nan)) FROM numbers(6);
SELECT multiIf(number = 0, toBFloat16(inf), number = 1, toBFloat16(-inf), toBFloat16(1.5)) FROM numbers(3);

-- Nullable result: a NULL branch, a Nullable branch and a Nullable condition.
SELECT toTypeName(multiIf(number = 0, toBFloat16(1), number = 1, NULL, toBFloat16(3))) FROM numbers(1);
SELECT multiIf(number = 0, toBFloat16(1), number = 1, NULL, toBFloat16(3)) FROM numbers(3);
SELECT multiIf(number = 0, toNullable(toBFloat16(number)), number = 1, toBFloat16(2), NULL) FROM numbers(3);
SELECT multiIf(if(number = 1, NULL, number = 0), toBFloat16(1), number = 1, toBFloat16(2), toBFloat16(3)) FROM numbers(3);

-- The columnar and the generic implementations agree.
SELECT
    (SELECT arraySort(groupArray(toString(multiIf(number % 3 = 0, toBFloat16(number / 7), number % 5 = 1, NULL, toBFloat16(-number))))) FROM numbers(100))
    = (SELECT arraySort(groupArray(toString(multiIf(number % 3 = 0, toBFloat16(number / 7), number % 5 = 1, NULL, toBFloat16(-number))))) FROM numbers(100) SETTINGS allow_execute_multiif_columnar = 0);
