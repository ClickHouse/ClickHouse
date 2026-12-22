-- `arrayCompact` of arrays of `Nullable` values of a fixed size (integers, decimals, dates, UUID, IP, enums, FixedString) and of floats.

SELECT arrayCompact([NULL, NULL, 1, 1, NULL, 2, 2]::Array(Nullable(UInt8))), arrayCompact([1, NULL]::Array(Nullable(Int64))), arrayCompact([]::Array(Nullable(Int8)));
SELECT arrayCompact([NULL, 1.5, 1.5, NULL, NULL, 2]::Array(Nullable(Decimal64(2)))), arrayCompact([1, 1, 1]::Array(Nullable(Decimal256(3))));
SELECT arrayCompact(x -> intDiv(x, 2), [1, 2, 3, NULL, NULL, 4]::Array(Nullable(UInt32))), arrayCompact(x -> if(x > 2, NULL, x), [1, 3, 4, 2]::Array(Nullable(UInt32)));
SELECT arrayCompact([0., -0., NULL, nan, nan]::Array(Nullable(Float64)));
SELECT arrayCompact(arrayMap(i -> if(i % 3 = 0, NULL, toInt16(intDiv(i, 2))), range(number))) FROM numbers(7);
SELECT sum(cityHash64(arrayCompact(arrayMap(i -> if(intDiv(i, 4) % 2 = 0, NULL, toDecimal64(i % 3 + number % 17, 4)), range(number % 40))))) FROM numbers(3000);
SELECT arrayCompact(['2024-01-01', '2024-01-01', NULL, '2024-01-02']::Array(Nullable(Date))), arrayCompact(['2024-01-01', '2024-01-01']::Array(Nullable(Date32)));
SELECT arrayCompact([toDateTime('2024-01-01 00:00:00', 'UTC'), toDateTime('2024-01-01 00:00:00', 'UTC'), NULL]::Array(Nullable(DateTime('UTC')))), arrayCompact([toDateTime64('2024-01-01 00:00:00.5', 3, 'UTC'), toDateTime64('2024-01-01 00:00:00.5', 3, 'UTC')]::Array(Nullable(DateTime64(3, 'UTC'))));
SELECT arrayCompact([toUUID('00000000-0000-0000-0000-000000000001'), toUUID('00000000-0000-0000-0000-000000000001'), NULL]::Array(Nullable(UUID)));
SELECT arrayCompact([toIPv4('1.2.3.4'), toIPv4('1.2.3.4'), NULL, toIPv4('1.2.3.5')]::Array(Nullable(IPv4))), arrayCompact([toIPv6('::1'), toIPv6('::1')]::Array(Nullable(IPv6)));
SELECT arrayCompact(['a', 'a', NULL, 'b']::Array(Nullable(Enum8('a' = 1, 'b' = 2)))), arrayCompact([true, true, NULL, false]::Array(Nullable(Bool)));
SELECT arrayCompact(['ab', 'ab', NULL, 'cd']::Array(Nullable(FixedString(2)))), arrayCompact(['abc', 'abc']::Array(Nullable(FixedString(3)))), arrayCompact(['abcd', 'abcd', 'x']::Array(Nullable(FixedString(4))));
SELECT sum(cityHash64(arrayCompact(arrayMap(i -> if(i % 5 = 0, NULL, toFixedString(toString(intDiv(i, 3) % 10), 1)), range(number % 30))))) FROM numbers(3000);
SELECT arrayCompact([NULL, 1.5, 1.5, NULL, NULL, 2]::Array(Nullable(Decimal64(2)))), arrayCompact([1, 1, 1]::Array(Nullable(Decimal256(3)))), arrayCompact([1, 1, 2]::Array(Nullable(Int128))), arrayCompact([3, 3, NULL]::Array(Nullable(UInt256)));
SELECT arrayCompact([0., -0., NULL, nan, nan]::Array(Nullable(Float64))), arrayCompact([0., -0., 1]::Array(Nullable(Float32))), arrayCompact([0., -0.]::Array(Nullable(BFloat16)));
