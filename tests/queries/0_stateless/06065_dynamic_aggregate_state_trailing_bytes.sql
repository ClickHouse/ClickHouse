-- A Dynamic value in an aggregate state: the null bit, the size of the type and the value (UInt64), then the
-- binary encoded type and the value. Bytes left inside the declared size must be rejected.

-- The state of groupUniqArray(tuple('x'::Dynamic)) and the same value with a declared size of 4 and an extra byte.
SELECT finalizeAggregation(CAST(unhex('010C000300000000000000150178'), 'AggregateFunction(groupUniqArray, Tuple(Dynamic))'));
SELECT finalizeAggregation(CAST(unhex('010D000400000000000000150178FF'), 'AggregateFunction(groupUniqArray, Tuple(Dynamic))')); -- { serverError INCORRECT_DATA }

-- groupArray keeps the order: 'x' adds the String variant, so 'y' is read into the existing variant.
SELECT finalizeAggregation(CAST(unhex('020C0003000000000000001501780C000300000000000000150179'), 'AggregateFunction(groupArray, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('020C0003000000000000001501780D000400000000000000150179FF'), 'AggregateFunction(groupArray, Dynamic)')); -- { serverError INCORRECT_DATA }

-- Values of many types survive the round trip through the aggregate state.
SELECT arrayMap(x -> dynamicType(x), groupArray(d)), groupArray(d)
FROM (SELECT arrayJoin([
    CAST(42::Int64, 'Dynamic'), CAST('str', 'Dynamic'), CAST([1, 2]::Array(Int64), 'Dynamic'),
    CAST(map('k', 1)::Map(String, UInt64), 'Dynamic'), CAST(tuple(1, 'b')::Tuple(a Int64, b String), 'Dynamic'),
    CAST('{"p":1}'::JSON, 'Dynamic'), CAST(toDecimal64(1.5, 2), 'Dynamic'), CAST(toFixedString('ab', 2), 'Dynamic'),
    CAST(true, 'Dynamic'), CAST(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), 'Dynamic'),
    CAST(toUUID('11111111-2222-3333-4444-555555555555'), 'Dynamic'), CAST(toIPv6('::1'), 'Dynamic'),
    CAST([CAST(1, 'Dynamic'), CAST('a', 'Dynamic')], 'Dynamic')]) AS d);

-- With no free type slot the value is kept in the shared variant as is, and an extra byte is rejected there too.
SELECT finalizeAggregation(CAST(unhex('010C000300000000000000150178'), 'AggregateFunction(groupArray, Dynamic(max_types=0))'));
SELECT finalizeAggregation(CAST(unhex('010D000400000000000000150178FF'), 'AggregateFunction(groupArray, Dynamic(max_types=0))')); -- { serverError INCORRECT_DATA }
