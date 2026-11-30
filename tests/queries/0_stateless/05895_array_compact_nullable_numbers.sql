-- `arrayCompact` of arrays of `Nullable` integers and decimals.

SELECT arrayCompact([NULL, NULL, 1, 1, NULL, 2, 2]::Array(Nullable(UInt8))), arrayCompact([1, NULL]::Array(Nullable(Int64))), arrayCompact([]::Array(Nullable(Int8)));
SELECT arrayCompact([NULL, 1.5, 1.5, NULL, NULL, 2]::Array(Nullable(Decimal64(2)))), arrayCompact([1, 1, 1]::Array(Nullable(Decimal256(3))));
SELECT arrayCompact(x -> intDiv(x, 2), [1, 2, 3, NULL, NULL, 4]::Array(Nullable(UInt32))), arrayCompact(x -> if(x > 2, NULL, x), [1, 3, 4, 2]::Array(Nullable(UInt32)));
SELECT arrayCompact([0., -0., NULL, nan, nan]::Array(Nullable(Float64)));
SELECT arrayCompact(arrayMap(i -> if(i % 3 = 0, NULL, toInt16(intDiv(i, 2))), range(number))) FROM numbers(7);
SELECT sum(cityHash64(arrayCompact(arrayMap(i -> if(intDiv(i, 4) % 2 = 0, NULL, toDecimal64(i % 3 + number % 17, 4)), range(number % 40))))) FROM numbers(3000);
