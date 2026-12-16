-- Fixed-size `GROUP BY` and `DISTINCT` keys mixing `LowCardinality` columns with dictionaries of more than 256 entries,
-- plain columns and `Nullable` columns give the same groups as the same keys without `LowCardinality`.
SET allow_suspicious_low_cardinality_types = 1;

SELECT count(), sum(c), sum(cityHash64(k1, k2))
FROM (SELECT toLowCardinality(number % 1000) AS k1, toUInt32(number % 7) AS k2, count() AS c FROM numbers(100000) GROUP BY k1, k2);
SELECT count(), sum(c), sum(cityHash64(k1, k2))
FROM (SELECT number % 1000 AS k1, toUInt32(number % 7) AS k2, count() AS c FROM numbers(100000) GROUP BY k1, k2);

SELECT count(), sum(c), sum(cityHash64(k1, k2, k3))
FROM (SELECT toLowCardinality(toFixedString(toString(number % 700), 3)) AS k1, toUInt16(number % 5) AS k2, toLowCardinality(toUInt8(number % 3)) AS k3, count() AS c FROM numbers(100000) GROUP BY k1, k2, k3);
SELECT count(), sum(c), sum(cityHash64(k1, k2, k3))
FROM (SELECT toFixedString(toString(number % 700), 3) AS k1, toUInt16(number % 5) AS k2, toUInt8(number % 3) AS k3, count() AS c FROM numbers(100000) GROUP BY k1, k2, k3);

SELECT count(), sum(cityHash64(k1, k2))
FROM (SELECT DISTINCT toLowCardinality(number % 300) AS k1, if(number % 11 = 0, NULL, toUInt32(number % 4)) AS k2 FROM numbers(50000));
SELECT count(), sum(cityHash64(k1, k2))
FROM (SELECT DISTINCT number % 300 AS k1, if(number % 11 = 0, NULL, toUInt32(number % 4)) AS k2 FROM numbers(50000));
