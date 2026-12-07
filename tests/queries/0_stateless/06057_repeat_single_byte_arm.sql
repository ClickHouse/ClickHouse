SELECT countIf(repeat(char(number), 1000) != arrayStringConcat(arrayWithConstant(1000, char(number))))
FROM numbers(256);

WITH char(number % 256) AS value, intDiv(number, 256) AS repetitions
SELECT countIf(repeat(value, repetitions) != arrayStringConcat(arrayWithConstant(repetitions, value)))
FROM numbers(1024);

SELECT countIf(repeat('\0', number) != arrayStringConcat(arrayWithConstant(number, '\0')))
FROM numbers(130);

SELECT countIf(repeat(unhex('FF'), number) != arrayStringConcat(arrayWithConstant(number, unhex('FF'))))
FROM numbers(130);

SELECT countIf(repeat(char(number), toUInt256(70)) != arrayStringConcat(arrayWithConstant(70, char(number))))
FROM numbers(256);
