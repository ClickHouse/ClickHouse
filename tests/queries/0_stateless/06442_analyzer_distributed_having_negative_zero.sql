-- The aggregation replaces negative zeros in the keys by positive zeros, so `HAVING` sees a single group `0`.
-- A `HAVING` conjunct with a floating-point key must not be moved to `WHERE` on the shards,
-- where it would see `-0.` in the source rows and remove them from the group.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS having_signed_zero;
CREATE TABLE having_signed_zero (k Float64, t Tuple(Float32, UInt8), i Int64) ENGINE = Memory;
INSERT INTO having_signed_zero SELECT if(number % 2 = 0, 0., -0.), (if(number % 2 = 0, 0., -0.), 1), number % 2 FROM numbers(10);

SELECT k, count()
FROM remote('127.0.0.1,127.0.0.2', currentDatabase(), having_signed_zero)
GROUP BY k
HAVING 1 / k > 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_enable_optimizations = 0, max_rows_to_group_by = 0;

SELECT k, count()
FROM remote('127.0.0.1,127.0.0.2', currentDatabase(), having_signed_zero)
GROUP BY k
HAVING 1 / k > 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT t, count()
FROM remote('127.0.0.1,127.0.0.2', currentDatabase(), having_signed_zero)
GROUP BY t
HAVING 1 / t.1 > 0
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_enable_optimizations = 0;

-- An integer key is still filtered on the shards.
SELECT i, count()
FROM remote('127.0.0.1,127.0.0.2', currentDatabase(), having_signed_zero)
GROUP BY i
HAVING i = 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, query_plan_enable_optimizations = 0;

DROP TABLE having_signed_zero;
