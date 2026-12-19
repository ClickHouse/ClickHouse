-- `-Sparkbar` over nested functions returning 512-bit integers and `Decimal512`.

SELECT maxSparkbar(4, 0, 3)(number, toUInt512(number + 1)) FROM numbers(4);
SELECT maxSparkbar(4, 0, 3)(number, toInt512(number) - 1) FROM numbers(4);
SELECT sumSparkbar(4, 0, 3)(number, toDecimal512(number, 2)) FROM numbers(4);

-- The query found by the AST fuzzer.
SELECT maxSparkbarOrNull(2, 0, toLowCardinality(9007199254740992))(number, toInt64(9223372036854775807) - if(number = 0, toInt64(4611686018427387904), toUInt512(0))) FROM numbers(1023);
