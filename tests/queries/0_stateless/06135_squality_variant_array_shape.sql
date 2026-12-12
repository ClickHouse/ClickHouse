SET in_null_as_unknown = 1;

WITH CAST([CAST([toUInt8(1)] AS Variant(Array(UInt8), String))]
    AS Array(Variant(Array(UInt8), String))) AS rhs
SELECT [toUInt8(1)] IN rhs, [toUInt8(1)] IN materialize(rhs);

SELECT count()
FROM
(
    SELECT [toUInt8(1)] AS a,
        CAST([CAST([toUInt8(1)] AS Variant(Array(UInt8), String))]
            AS Array(Variant(Array(UInt8), String))) AS b
)
WHERE a IN materialize(b);

DROP TABLE IF EXISTS squality_variant_array_shape;
CREATE TABLE squality_variant_array_shape
(
    a Array(UInt8),
    b Array(Variant(Array(UInt8), String)),
    CONSTRAINT matching_member CHECK a IN materialize(b)
) ENGINE = Memory;
INSERT INTO squality_variant_array_shape
SELECT [toUInt8(1)], CAST([CAST([toUInt8(1)] AS Variant(Array(UInt8), String))]
    AS Array(Variant(Array(UInt8), String)));
SELECT count() FROM squality_variant_array_shape;
DROP TABLE squality_variant_array_shape;
