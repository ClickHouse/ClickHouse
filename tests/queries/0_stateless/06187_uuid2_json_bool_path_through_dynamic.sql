-- A `JSON` value with a `UUID2` typed path is the same `Field` when taken through `Dynamic` and when taken directly,
-- also for its other typed paths, such as `Bool`.

WITH CAST('{"a":true,"u":"00000000-0000-0000-0000-000000000001"}' AS JSON(a Bool, u UUID2)) AS j
SELECT transform(CAST(j AS Dynamic), [j], [7], 0), transform(j, [j], [7], 0), transform(j, [CAST(j AS Dynamic)], [7], 0);

WITH CAST('{"a":true,"u":"00000000-0000-0000-0000-000000000001"}' AS JSON(a Bool, u UUID2)) AS j
SELECT length((sumMapFiltered([j])([CAST(j AS Dynamic)], [7])).1), (sumMapFiltered([j])([CAST(j AS Dynamic)], [7])).2;

WITH CAST('{"a":true,"u":"00000000-0000-0000-0000-000000000001"}' AS JSON(a Bool, u UUID)) AS j
SELECT transform(CAST(j AS Dynamic), [j], [7], 0), transform(j, [j], [7], 0), transform(j, [CAST(j AS Dynamic)], [7], 0);
