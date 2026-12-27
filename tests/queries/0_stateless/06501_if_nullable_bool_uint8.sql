-- Adding nullability must preserve the same UInt8 bytes as row-wise selection.
WITH materialize(toUInt8(2)) AS x
SELECT
    toUInt8(if(0, toNullable(false), x)),
    toUInt8(if(materialize(0), toNullable(false), x)),
    toUInt8(if(NULL, toNullable(false), x));

SELECT
    toUInt8(if(1, x, toNullable(true))),
    toUInt8(if(materialize(1), x, toNullable(true)))
FROM (SELECT arrayJoin([0, 1, 2, 255]::Array(UInt8)) AS x)
ORDER BY x;
