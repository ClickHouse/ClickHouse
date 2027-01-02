SET enable_analyzer = 1;
SET allow_experimental_group_by_with_cluster = 1;

-- An empty grouping set `()` before the cluster key must not shift the cluster key to another column.
SELECT x, y, count()
FROM VALUES('x UInt8, y UInt8', (1, 0), (2, 0))
GROUP BY (), x WITH CLUSTER 1, y
ORDER BY x;

SELECT x, count()
FROM VALUES('x UInt8, y UInt8', (1, 0), (2, 0))
GROUP BY (), x WITH CLUSTER 1
ORDER BY x;

SELECT x, y, count()
FROM VALUES('x UInt8, y UInt8', (1, 0), (2, 0), (5, 1))
GROUP BY (), y, (), x WITH CLUSTER 1
ORDER BY x;

-- Distinct NaN payloads of `Float32` and `BFloat16` are distinct groups at distance 0, as in the exact `GROUP BY`.
SELECT reinterpretAsUInt32(x), count()
FROM
(
    SELECT reinterpretAsFloat32(toUInt32(2139095041 + number * 4194304)) AS x
    FROM numbers(2)
)
GROUP BY x WITH CLUSTER 0
ORDER BY reinterpretAsUInt32(x);

SELECT reinterpretAsUInt16(x), count()
FROM
(
    SELECT reinterpret(toUInt16(32641 + number * 64), 'BFloat16') AS x
    FROM numbers(2)
)
GROUP BY x WITH CLUSTER 0
ORDER BY reinterpretAsUInt16(x);

-- `-0.` and `0.` are still one group.
SELECT x, count()
FROM VALUES('x Float32', (0.), (-0.), (1.))
GROUP BY x WITH CLUSTER 0
ORDER BY x;

-- `HAVING` on the cluster key must not be moved before the clustering (it would change the cluster membership):
-- the representative of the cluster {1, 2, 3} is 1, so nothing is returned.
SELECT 'having';
SELECT x, count() FROM remote('127.0.0.{1,2}', values('x UInt8', 1, 2, 3)) GROUP BY x WITH CLUSTER 1 HAVING x >= 1 AND x != 1 ORDER BY x;
SELECT x, count() FROM values('x UInt8', 1, 2, 3) GROUP BY x WITH CLUSTER 1 HAVING x != 1 ORDER BY x
SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1;
