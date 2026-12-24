CREATE TEMPORARY TABLE variant_keys (m Map(Variant(Bool, Int32), Int32));
INSERT INTO variant_keys SELECT map(
    CAST(true AS Variant(Bool, Int32)), 42,
    CAST(toInt32(1) AS Variant(Bool, Int32)), 43,
    CAST(true AS Variant(Bool, Int32)), 44);

-- The two alternatives both represent 1. Match the discriminator and take the first duplicate.
SELECT m[mapKeys(m)[1]], m[mapKeys(m)[2]], m[true], m[toInt32(1)], m[toInt32(2)],
       arrayElementOrNull(m, toInt32(2)) FROM variant_keys;

-- Constant map, varying keys.
WITH map(CAST(true AS Variant(Bool, Int32)), 42, CAST(toInt32(1) AS Variant(Bool, Int32)), 43) AS m
SELECT m[toInt32(number)] FROM numbers(2) ORDER BY number;

SELECT map(toDecimal64(1, 2), 42)[toDecimal64(1, 2)];
WITH map(toDecimal64(number, 2), 42) AS m
SELECT m[mapKeys(m)[1]], m[toDecimal64(0, 2)] FROM numbers(2) ORDER BY number;

SET enable_time_time64_type = 1;
WITH toDateTime64('2020-01-01 00:00:00', 3, 'UTC') AS k SELECT map(k, 42)[k];
WITH toTime64('10:00:00', 3) AS k SELECT map(k, 42)[k];
