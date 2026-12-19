-- Hash functions serialize the values of the types without a contiguous representation, many rows into one buffer at a time.
-- The hash of each row must not depend on the other rows: compare with the hashes of the same values one row at a time.

DROP TABLE IF EXISTS t_hash_serialized_values_chunks;

CREATE TABLE t_hash_serialized_values_chunks
(
    n UInt64,
    v Variant(UInt64, String, Array(UInt8)),
    m Map(String, UInt64),
    d Dynamic,
    st AggregateFunction(groupArray, String)
)
ENGINE = MergeTree ORDER BY n SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_hash_serialized_values_chunks SELECT
    number,
    multiIf(number % 7 = 0, NULL, number % 3 = 0, number::Variant(UInt64, String, Array(UInt8)),
        number % 3 = 1, if(number % 500 = 1, repeat('x', 70000 + number), toString(number))::Variant(UInt64, String, Array(UInt8)),
        range(number % 5)::Variant(UInt64, String, Array(UInt8))),
    mapFromArrays(arrayMap(x -> toString(x), range(number % 4)), range(number % 4)),
    if(number % 2 = 0, number::Dynamic, toString(number)::Dynamic),
    arrayReduce('groupArrayState', arrayMap(x -> toString(x), range(number % 3)))
FROM numbers(3000);

SELECT
    sum(xxHash64(v)), sum(cityHash64(v)), sum(murmurHash3_64(v)), sum(xxh3(v)), sum(murmurHash2_32(v)), sum(sipHash64(v)),
    sum(xxHash64(v, n)), sum(cityHash64(n, v, m)), sum(xxHash64(d)), sum(xxHash64(st)),
    sum(sipHash64Keyed((n, n * 3), v)), sum(sipHash64Keyed((n, n * 3), n, v)),
    sum(murmurHash2_64(v)), sum(murmurHash3_32(v)), sum(kafkaMurmurHash(v)), sum(gccMurmurHash(v))
FROM t_hash_serialized_values_chunks;

-- One row per block.
SELECT
    max(rowNumberInBlock()),
    sum(xxHash64(v)), sum(cityHash64(v)), sum(murmurHash3_64(v)), sum(xxh3(v)), sum(murmurHash2_32(v)), sum(sipHash64(v)),
    sum(xxHash64(v, n)), sum(cityHash64(n, v, m)), sum(xxHash64(d)), sum(xxHash64(st)),
    sum(sipHash64Keyed((n, n * 3), v)), sum(sipHash64Keyed((n, n * 3), n, v)),
    sum(murmurHash2_64(v)), sum(murmurHash3_32(v)), sum(kafkaMurmurHash(v)), sum(gccMurmurHash(v))
FROM t_hash_serialized_values_chunks SETTINGS max_block_size = 1;

-- Constant arguments.
SELECT DISTINCT xxHash64(v), cityHash64(v, n % 1)
FROM (SELECT n, 'abc'::Variant(UInt64, String, Array(UInt8)) AS v FROM t_hash_serialized_values_chunks);

-- Rows that pass the size of a chunk together.
SELECT sum(xxHash64(x)), sum(murmurHash3_64(x)), sum(cityHash64(x, n))
FROM (SELECT number AS n, repeat('x', if(number % 2 = 0, 64000, 995000))::Variant(UInt64, String) AS x FROM numbers(6));

-- Empty `JSON` objects between nonempty ones.
SELECT sum(xxHash64(j)), sum(cityHash64(j)), sum(murmurHash3_64(j))
FROM (SELECT if(number % 3 = 0, '{}', concat('{"a":', toString(number), '}'))::JSON AS j FROM numbers(1000));
SELECT sum(xxHash64(j)), sum(cityHash64(j)), sum(murmurHash3_64(j))
FROM (SELECT if(number % 3 = 0, '{}', concat('{"a":', toString(number), '}'))::JSON AS j FROM numbers(1000)) SETTINGS max_block_size = 1;

DROP TABLE t_hash_serialized_values_chunks;
