-- Persisted aggregate states must have the same bytes on little and big endian hosts:
-- fixed-size numbers are little endian, `IPv6` is in network order, and the length fields are little endian.

SELECT 'serialize';
SELECT hex(groupUniqArrayState(tuple(toUInt32(16909060), toIPv6('2001:db8::102:304'), ['ab'])));
SELECT hex(groupUniqArrayState(tuple(toUInt32(16909060), toDecimal64(1.5, 2))));
SELECT hex(groupUniqArrayState(toIPv4('1.2.3.4')));
SELECT hex(groupUniqArrayState(toIPv4('1.2.3.4')::Dynamic));

SELECT 'deserialize';
SELECT finalizeAggregation(CAST(unhex('01270403020120010DB800000000000000000102030401000000000000000300000000000000616200'), 'AggregateFunction(groupUniqArray, Tuple(UInt32, IPv6, Array(String)))'));
SELECT finalizeAggregation(CAST(unhex('010C040302019600000000000000'), 'AggregateFunction(groupUniqArray, Tuple(UInt32, Decimal64(2)))'));

-- groupUniqArray(IPv4): one element 1.2.3.4; UInt32 key serialized as little-endian.
SELECT finalizeAggregation(CAST(unhex('0104030201'), 'AggregateFunction(groupUniqArray, IPv4)'));
-- groupUniqArray(Dynamic) containing IPv4('1.2.3.4'):
-- ColumnDynamic arena format: null_bit(1) + size_le(8) + encodeDataType + serializeBinary(IPv4).
-- serializeBinary(column, row) must write the IPv4 value as little-endian.
SELECT finalizeAggregation(CAST(unhex('010E0005000000000000002804030201'), 'AggregateFunction(groupUniqArray, Dynamic)'));

SELECT 'serialize: all types';
-- fixed-width types: every multi-byte type is little endian, `UInt8` (the second tuple element) has no byte order
SELECT hex(groupUniqArrayState(tuple(toUInt16(258), 1)));
SELECT hex(groupUniqArrayState(tuple(toInt16(-2), 1)));
SELECT hex(groupUniqArrayState(tuple(toUInt64(72623859790382856), 1)));
SELECT hex(groupUniqArrayState(tuple(toInt64(-2), 1)));
SELECT hex(groupUniqArrayState(tuple(reinterpretAsUInt128(unhex('000102030405060708090A0B0C0D0E0F')), 1)));
SELECT hex(groupUniqArrayState(tuple(reinterpretAsInt128(unhex('000102030405060708090A0B0C0D0E0F')), 1)));
SELECT hex(groupUniqArrayState(tuple(reinterpretAsUInt256(unhex('000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F')), 1)));
SELECT hex(groupUniqArrayState(tuple(reinterpretAsInt256(unhex('000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F')), 1)));
SELECT hex(groupUniqArrayState(tuple(toFloat32(1.5), 1)));
SELECT hex(groupUniqArrayState(tuple(toFloat64(1.5), 1)));
SELECT hex(groupUniqArrayState(tuple(toBFloat16(1.5), 1)));
SELECT hex(groupUniqArrayState(tuple(toDate(258), 1)));
SELECT hex(groupUniqArrayState(tuple(toDate32(258), 1)));
SELECT hex(groupUniqArrayState(tuple(toDateTime(16909060, 'UTC'), 1)));
SELECT hex(groupUniqArrayState(tuple(toDateTime64('2020-01-02 03:04:05.678', 3, 'UTC'), 1)));
SELECT hex(groupUniqArrayState(tuple(toUUID('00010203-0405-0607-0809-0a0b0c0d0e0f'), 1)));
SELECT hex(groupUniqArrayState(tuple(CAST('a', 'Enum16(\'a\' = 258)'), 1)));
SELECT hex(groupUniqArrayState(tuple(toDecimal32('123456.78', 2), 1)));
SELECT hex(groupUniqArrayState(tuple(toDecimal128('1234567890123456789012345678.90', 2), 1)));
SELECT hex(groupUniqArrayState(tuple(toDecimal256('12345678901234567890123456789012345678901234567890123456789012345678.90', 2), 1)));
-- `Nullable`: one null byte followed by the little endian value
SELECT hex(groupUniqArrayState(tuple(CAST(toUInt32(16909060), 'Nullable(UInt32)'), 1)));
SELECT hex(groupUniqArrayState(tuple(CAST(toUInt64(72623859790382856), 'Nullable(UInt64)'), 1)));
SELECT hex(groupUniqArrayState(tuple(CAST(NULL, 'Nullable(UInt32)'), 1)));
-- `Array` and `Map`: the array size and the element widths
SELECT hex(groupUniqArrayState(tuple([toUInt32(16909060), 2], 1)));
SELECT hex(groupUniqArrayState(tuple(CAST([], 'Array(UInt32)'), 1)));
SELECT hex(groupUniqArrayState(tuple([[toUInt16(258)], []], 1)));
SELECT hex(groupUniqArrayState(tuple([(toUInt16(258), 'a')], 1)));
SELECT hex(groupUniqArrayState(tuple(map('a', toUInt32(16909060)), 1)));
-- `Dynamic`: the size of the type and value, and the value of every kind of type
SELECT hex(groupUniqArrayState('ab'::Dynamic));
SELECT hex(groupUniqArrayState(toUInt64(72623859790382856)::Dynamic));
SELECT hex(groupUniqArrayState([toUInt32(16909060)]::Dynamic));
SELECT hex(groupUniqArrayState(toUUID('00010203-0405-0607-0809-0a0b0c0d0e0f')::Dynamic));
-- two `Dynamic` values in one tuple
SELECT hex(groupUniqArrayState((toUInt16(258)::Dynamic, toUInt16(258)::Dynamic)));
-- `JSON`: the number of paths, the size of every path and the size of every value
SELECT hex(groupUniqArrayState('{"a":1}'::JSON));
SELECT hex(groupUniqArrayState('{"a":1,"b":"x"}'::JSON));
SELECT hex(groupUniqArrayState('{"a":[1,2]}'::JSON));
SELECT hex(groupUniqArrayState('{"a":1,"b":2}'::JSON(max_dynamic_paths=1)));
SELECT hex(groupUniqArrayState('{"a":1,"b":2}'::JSON(a UInt32)));
-- Sizes of 256 and more: the second byte of the little endian size is not zero (`2D01`, `2C01`, `2F01`).
SELECT substring(hex(groupUniqArrayState(tuple(repeat('a', 300), 1))), 1, 40);
SELECT substring(hex(groupUniqArrayState(tuple(arrayMap(x -> toUInt8(1), range(300)), 1))), 1, 40);
SELECT substring(hex(groupUniqArrayState(repeat('a', 300)::Dynamic)), 1, 40);

SELECT 'deserialize: all types';
-- fixed-width types: every multi-byte type is little endian, `UInt8` (the second tuple element) has no byte order
SELECT finalizeAggregation(CAST(unhex('0103020101'), 'AggregateFunction(groupUniqArray, Tuple(UInt16, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0103FEFF01'), 'AggregateFunction(groupUniqArray, Tuple(Int16, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0109080706050403020101'), 'AggregateFunction(groupUniqArray, Tuple(UInt64, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0109FEFFFFFFFFFFFFFF01'), 'AggregateFunction(groupUniqArray, Tuple(Int64, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0111000102030405060708090A0B0C0D0E0F01'), 'AggregateFunction(groupUniqArray, Tuple(UInt128, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0111000102030405060708090A0B0C0D0E0F01'), 'AggregateFunction(groupUniqArray, Tuple(Int128, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0121000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F01'), 'AggregateFunction(groupUniqArray, Tuple(UInt256, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0121000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F01'), 'AggregateFunction(groupUniqArray, Tuple(Int256, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01050000C03F01'), 'AggregateFunction(groupUniqArray, Tuple(Float32, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0109000000000000F83F01'), 'AggregateFunction(groupUniqArray, Tuple(Float64, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0103C03F01'), 'AggregateFunction(groupUniqArray, Tuple(BFloat16, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0103020101'), 'AggregateFunction(groupUniqArray, Tuple(Date, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01050201000001'), 'AggregateFunction(groupUniqArray, Tuple(Date32, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01050403020101'), 'AggregateFunction(groupUniqArray, Tuple(DateTime(\'UTC\'), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01092ECF35646F01000001'), 'AggregateFunction(groupUniqArray, Tuple(DateTime64(3, \'UTC\'), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('011107060504030201000F0E0D0C0B0A090801'), 'AggregateFunction(groupUniqArray, Tuple(UUID, UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0103020101'), 'AggregateFunction(groupUniqArray, Tuple(Enum16(\'a\' = 258), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01054E61BC0001'), 'AggregateFunction(groupUniqArray, Tuple(Decimal32(2), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0111D20A3F4EEEE073C3F60FE98E0100000001'), 'AggregateFunction(groupUniqArray, Tuple(Decimal128(2), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0121D20A3FCE96F1CFACCB9869D7C22F162FBA394466378926F42D4CECCA2D00000001'), 'AggregateFunction(groupUniqArray, Tuple(Decimal256(2), UInt8))'));
-- `Nullable`: one null byte followed by the little endian value
SELECT finalizeAggregation(CAST(unhex('0106000403020101'), 'AggregateFunction(groupUniqArray, Tuple(Nullable(UInt32), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('010A00080706050403020101'), 'AggregateFunction(groupUniqArray, Tuple(Nullable(UInt64), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01020101'), 'AggregateFunction(groupUniqArray, Tuple(Nullable(UInt32), UInt8))'));
-- `Array` and `Map`: the array size and the element widths
SELECT finalizeAggregation(CAST(unhex('01110200000000000000040302010200000001'), 'AggregateFunction(groupUniqArray, Tuple(Array(UInt32), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0109000000000000000001'), 'AggregateFunction(groupUniqArray, Tuple(Array(UInt32), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('011B020000000000000001000000000000000201000000000000000001'), 'AggregateFunction(groupUniqArray, Tuple(Array(Array(UInt16)), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('0115010000000000000002010200000000000000610001'), 'AggregateFunction(groupUniqArray, Tuple(Array(Tuple(UInt16, String)), UInt8))'));
SELECT finalizeAggregation(CAST(unhex('01170100000000000000020000000000000061000403020101'), 'AggregateFunction(groupUniqArray, Tuple(Map(String, UInt32), UInt8))'));
-- `Dynamic`: the size of the type and value, and the value of every kind of type
SELECT finalizeAggregation(CAST(unhex('010D00040000000000000015026162'), 'AggregateFunction(groupUniqArray, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('010101'), 'AggregateFunction(groupUniqArray, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('0112000900000000000000040807060504030201'), 'AggregateFunction(groupUniqArray, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('01100007000000000000001E030104030201'), 'AggregateFunction(groupUniqArray, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('011A0011000000000000001D07060504030201000F0E0D0C0B0A0908'), 'AggregateFunction(groupUniqArray, Dynamic)'));
-- two `Dynamic` values in one tuple
SELECT finalizeAggregation(CAST(unhex('0118000300000000000000020201000300000000000000020201'), 'AggregateFunction(groupUniqArray, Tuple(Dynamic, Dynamic))'));
-- `JSON`: the number of paths, the size of every path and the size of every value
SELECT finalizeAggregation(CAST(unhex('0122010000000000000001000000000000006109000000000000000A0100000000000000'), 'AggregateFunction(groupUniqArray, JSON)'));
SELECT finalizeAggregation(CAST(unhex('0136020000000000000001000000000000006109000000000000000A01000000000000000100000000000000620300000000000000150178'), 'AggregateFunction(groupUniqArray, JSON)'));
SELECT finalizeAggregation(CAST(unhex('012F010000000000000001000000000000006116000000000000001E230A02000100000000000000000200000000000000'), 'AggregateFunction(groupUniqArray, JSON)'));
SELECT finalizeAggregation(CAST(unhex('013C020000000000000001000000000000006109000000000000000A010000000000000001000000000000006209000000000000000A0200000000000000'), 'AggregateFunction(groupUniqArray, JSON(max_dynamic_paths=1))'));
SELECT finalizeAggregation(CAST(unhex('012601000000010000000000000001000000000000006209000000000000000A0200000000000000'), 'AggregateFunction(groupUniqArray, JSON(a UInt32))'));
-- Sizes of 256 and more.
SELECT arrayMap(x -> length(x.1), finalizeAggregation(CAST(unhex(concat('01B602', '2D01000000000000', repeat('61', 300), '00', '01')), 'AggregateFunction(groupUniqArray, Tuple(String, UInt8))')));
SELECT arrayMap(x -> length(x.1), finalizeAggregation(CAST(unhex(concat('01B502', '2C01000000000000', repeat('01', 300), '01')), 'AggregateFunction(groupUniqArray, Tuple(Array(UInt8), UInt8))')));
SELECT arrayMap(x -> length(dynamicElement(x, 'String')), finalizeAggregation(CAST(unhex(concat('01B80200', '2F01000000000000', '15AC02', repeat('61', 300))), 'AggregateFunction(groupUniqArray, Dynamic)')));
