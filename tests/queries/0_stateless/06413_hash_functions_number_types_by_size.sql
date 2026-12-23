-- Each hash function over the numbers of each type: a full column, a constant and an element of a tuple.
-- The values must stay the same, they can be stored or used as sharding keys.

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(sipHash64(number), 'DateTime64(3)') AS x, reinterpret(sipHash64(toUInt64(123456789)), 'DateTime64(3)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT toTime64(toInt64(number) * 3607 - 1000000, 3) AS x, toTime64(toInt64(toUInt64(123456789)) * 3607 - 1000000, 3) AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT toTime(toInt32(number) * 3607 - 1000000) AS x, toTime(toInt32(toUInt64(123456789)) * 3607 - 1000000) AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT toIntervalSecond(reinterpretAsInt64(sipHash64(number))) AS x, toIntervalSecond(reinterpretAsInt64(sipHash64(toUInt64(123456789)))) AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt16(sipHash64(number) % 65536), 'BFloat16') AS x, reinterpret(toUInt16(sipHash64(toUInt64(123456789)) % 65536), 'BFloat16') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt32(sipHash64(number) % 4294967296), 'Decimal32(2)') AS x, reinterpret(toUInt32(sipHash64(toUInt64(123456789)) % 4294967296), 'Decimal32(2)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(sipHash64(number), 'Decimal64(3)') AS x, reinterpret(sipHash64(toUInt64(123456789)), 'Decimal64(3)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(reinterpretAsUInt128(sipHash128(number)), 'Decimal128(5)') AS x, reinterpret(reinterpretAsUInt128(sipHash128(toUInt64(123456789))), 'Decimal128(5)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'Decimal256(7)') AS x, reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'Decimal256(7)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'Decimal512(9)') AS x, reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'Decimal512(9)') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(reinterpretAsUInt128(sipHash128(number)), 'Int128') AS x, reinterpret(reinterpretAsUInt128(sipHash128(toUInt64(123456789))), 'Int128') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(reinterpretAsUInt128(sipHash128(number)), 'UInt128') AS x, reinterpret(reinterpretAsUInt128(sipHash128(toUInt64(123456789))), 'UInt128') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'Int256') AS x, reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'Int256') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'UInt256') AS x, reinterpret(toUInt256(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'UInt256') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'Int512') AS x, reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'Int512') AS c, number FROM numbers(1000));

SELECT toTypeName(x),
    sum(sipHash64(x)), sum(halfMD5(x)), sum(cityHash64(x)), sum(farmFingerprint64(x)), sum(farmHash64(x)),
    sum(metroHash64(x)), sum(murmurHash2_32(x)), sum(murmurHash2_64(x)), sum(gccMurmurHash(x)), sum(kafkaMurmurHash(x)),
    sum(murmurHash3_32(x)), sum(murmurHash3_64(x)), sum(javaHash(x)), sum(javaHashUTF16LE(x)), sum(hiveHash(x)),
    sum(xxHash32(x)), sum(xxHash64(x)), sum(xxh3(x)), sum(xxh3_128(x)), sum(wyHash64(x)),
    sum(reinterpretAsUInt128(sipHash128(x))), sum(reinterpretAsUInt128(sipHash128Reference(x))),
    sum(reinterpretAsUInt128(murmurHash3_128(x))), sum(sipHash64Keyed((toUInt64(1), toUInt64(2)), x)),
    sum(reinterpretAsUInt128(sipHash128Keyed((toUInt64(1), toUInt64(2)), x))), sum(sipHash64Keyed((number, toUInt64(2)),
    x)), sum(cityHash64(x, number)), sum(xxh3(number, x)), sum(cityHash64((x, number))), sum(cityHash64(c)),
    sum(xxh3(c)), sum(sipHash64Keyed((number, toUInt64(2)), c)), sum(cityHash64(number, c))
FROM (SELECT reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(number))) * 1000003, 'UInt512') AS x, reinterpret(toUInt512(reinterpretAsUInt128(sipHash128(toUInt64(123456789)))) * 1000003, 'UInt512') AS c, number FROM numbers(1000));

SET allow_suspicious_low_cardinality_types = 1;
SELECT toTypeName(x), sum(cityHash64(x)), sum(xxh3(x)), sum(cityHash64(tuple(x))), sum(xxh3(tuple(x)))
FROM (SELECT toLowCardinality(toUInt32(sipHash64(number) % 4294967296)) AS x FROM numbers(1000));
