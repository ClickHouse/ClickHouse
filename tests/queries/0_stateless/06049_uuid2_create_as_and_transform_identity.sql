-- `CREATE TABLE ... AS` keeps the already resolved types of the source with `uuid_type_version = 2`.
DROP TABLE IF EXISTS src_06049;
DROP TABLE IF EXISTS dst_06049;

CREATE TABLE src_06049
(
    v Variant(UUID, String),
    u UUID DEFAULT variantElement(v, 'UUID')
) ENGINE = Memory;

SET uuid_type_version = 2;
CREATE TABLE dst_06049 AS src_06049;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'dst_06049' ORDER BY position;

DROP TABLE dst_06049;
DROP TABLE src_06049;

-- `transform` with a lookup of the same type does not need to compare the values in the layout of `UUID`.
SET allow_suspicious_variant_types = 1;
WITH CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2)) AS v
SELECT transform(v, [v], [7], 0);

-- `groupArraySorted` of a `Variant` without `UUID2`.
SELECT groupArraySorted(3)(CAST(toUInt64(100 - number) AS Variant(UInt64, String))) FROM numbers(100);
SELECT number % 2 AS k, groupArraySorted(2)(CAST(toUInt64(100 - number) AS Variant(UInt64, String))) FROM numbers(100) GROUP BY k ORDER BY k;
