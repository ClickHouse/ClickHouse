-- `sipHash64` and `sipHash128` serialize the values of a `Variant` column a range of rows at a time.
-- The hash of each row must not depend on the other rows: compare blocks of many rows with blocks of one row.

DROP TABLE IF EXISTS t_hash_serialized_variant_range;

CREATE TABLE t_hash_serialized_variant_range (n UInt64, v Variant(UInt64, String, Array(UInt8)))
ENGINE = MergeTree ORDER BY n;

INSERT INTO t_hash_serialized_variant_range SELECT
    number,
    multiIf(number % 7 = 0, NULL, number % 3 = 0, number::Variant(UInt64, String, Array(UInt8)),
        number % 3 = 1, if(number % 500 = 1, repeat('x', 70000 + number), toString(number))::Variant(UInt64, String, Array(UInt8)),
        range(number % 5)::Variant(UInt64, String, Array(UInt8)))
FROM numbers(3000);

SELECT sum(sipHash64(v)), sum(reinterpretAsUInt128(sipHash128(v))), sum(sipHash64(n, v)), sum(sipHash64(tuple(v, n))), sum(sipHash64([v, v]))
FROM t_hash_serialized_variant_range;

SELECT sum(sipHash64(v)), sum(reinterpretAsUInt128(sipHash128(v))), sum(sipHash64(n, v)), sum(sipHash64(tuple(v, n))), sum(sipHash64([v, v]))
FROM t_hash_serialized_variant_range SETTINGS max_block_size = 1;

-- Only NULLs.
SELECT DISTINCT sipHash64(v) FROM (SELECT NULL::Variant(UInt64, String) AS v FROM numbers(1000));

DROP TABLE t_hash_serialized_variant_range;
