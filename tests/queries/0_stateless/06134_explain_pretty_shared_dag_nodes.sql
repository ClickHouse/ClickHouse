-- https://github.com/ClickHouse/ClickHouse/issues/139520

DROP TABLE IF EXISTS tbl_00001;
DROP TABLE IF EXISTS tbl_002;

CREATE TABLE tbl_00001
(
    col_1 String,
    col_02 String,
    col_000003 Int32,
    col_00000004 String,
    col_000000005 DateTime64(6, 'UTC'),
    col_00000006 DateTime64(6, 'UTC'),
    col_000000007 Int32,
    col_0000000000000008 Int16,
    col_000009 Int32,
    col_00000000000000000010 Float64,
    col_000000000000000011 Float64,
    col_00012 UInt8,
    col_00000013 String,
    col_0000000000014 Array(Tuple(DateTime64(6, 'UTC'), DateTime64(6, 'UTC')))
)
ENGINE = Memory;

CREATE TABLE tbl_002
(
    col_000015 String,
    col_0000016 String,
    col_1 String
)
ENGINE = Memory;

SET max_memory_usage = 1000000000;

SELECT count() > 0, sum(length(explain)) < 1000000
FROM
(
    EXPLAIN actions = 1, compact = 1, pretty = 1
    WITH cte_000000001 AS (SELECT tbl_00001.col_1 AS col_1, toString(tbl_00001.col_0000000000000008) AS al_00001, tbl_00001.col_000009 AS col_000009, tbl_00001.col_000003 AS col_000003, tbl_00001.col_00000004 AS col_00000004, splitByChar(' ', tbl_00001.col_02)[1] AS al_000000002, toUInt8(tbl_00001.col_00012) AS col_00012, tuple(tbl_00001.col_00000006, tbl_00001.col_000000005, tbl_00001.col_0000000000000008, tbl_00001.col_000009, isNull(tbl_00001.col_000000007), ifNull(tbl_00001.col_000000007, 0)) AS al_00003, toDate32(tbl_00001.col_00000006) AS al_4, tbl_00001.col_000000000000000011 AS al_00000005, tbl_00001.col_00000000000000000010 AS al_0000000006, toUInt8(tbl_00001.col_00000013 IN ('val1xxx', 'val2xxx')) AS al_000000000000007, tbl_00001.col_0000000000014 AS col_0000000000014
        FROM tbl_00001),

    cte_00002 AS (SELECT cte_000000001.col_1 AS col_1, cte_000000001.al_00001 AS al_00001, cte_000000001.col_000009 AS col_000009, cte_000000001.col_000003 AS col_000003, any(cte_000000001.col_00000004) AS col_00000004, cte_000000001.al_000000002 AS al_000000002, any(cte_000000001.col_00012) AS col_00012, arraySort(r -> (r.1), groupArray(tuple(cte_000000001.al_00003, cte_000000001.al_4, cte_000000001.al_00000005, cte_000000001.al_0000000006, cte_000000001.al_000000000000007, cte_000000001.col_0000000000014))) AS tbl_00001
        FROM cte_000000001
        GROUP BY cte_000000001.col_1, cte_000000001.al_00001, cte_000000001.col_000009, cte_000000001.col_000003, cte_000000001.al_000000002),

    cte_000000000003 AS (SELECT cte_00002.col_1 AS col_1, cte_00002.al_00001 AS al_00001, cte_00002.col_000009 AS col_000009, cte_00002.col_000003 AS col_000003, cte_00002.col_00000004 AS col_00000004, cte_00002.al_000000002 AS al_000000002, al_0000008 AS al_0000008, arrayMap(r -> (r.2), cte_00002.tbl_00001) AS al_00009, arrayMap(r -> (r.3), cte_00002.tbl_00001) AS al_0000010, arrayMap(r -> (r.4), cte_00002.tbl_00001) AS al_000000011, arrayMap(r -> (r.5), cte_00002.tbl_00001) AS al_00000012, arrayMap(r -> (r.6), cte_00002.tbl_00001) AS al_00000000013, arraySort(arrayDistinct(arrayConcat([toDate32('2020-01-01')], arrayFilter(d -> ((d > toDate32('2020-01-01')) AND (d <= toDate32('2020-12-31'))), arrayConcat(al_00009, arrayMap(d -> (d + al_0000008), al_00009), arrayFlatten(arrayMap(p -> [toDate32(toTimeZone(p.1, 'UTC')) - 1, toDate32(toTimeZone(p.1, 'UTC')), toDate32(toTimeZone(ifNull(p.2, p.1), 'UTC')) - 1, toDate32(toTimeZone(ifNull(p.2, p.1), 'UTC'))], arrayFlatten(al_00000000013)))))))) AS al_00014, arrayMap(x_val -> arrayFirstIndex(d -> (d > (x_val - al_0000008)), al_00009), al_00014) AS al_000015, arrayMap(x_val -> arrayLastIndex(d -> (d <= x_val), al_00009), al_00014) AS al_00016, arrayMap((x_val, f, l) -> if((f > 0) AND (l >= f) AND ((al_0000010[f]) IS NOT NULL) AND ((al_000000011[l]) IS NOT NULL) AND (NOT arrayExists(x -> (x = 1), arraySlice(al_00000012, f, (l - f) + 1))) AND (NOT arrayExists(p -> (((p.1) <= toDateTime64(x_val + 1, 6, 'UTC')) AND (((p.2) IS NULL) OR (toDateTime64(x_val + 1, 6, 'UTC') < (p.2)))), al_00000000013[l])) AND ((cte_00002.col_00012 = 1) OR ((al_0000010[f]) != 0)), if(cte_00002.col_00012 = 1, (al_000000011[l]) - (al_0000010[f]), (((al_000000011[l]) - (al_0000010[f])) / abs(al_0000010[f])) * 100), NULL), al_00014, al_000015, al_00016) AS al_00000017, arrayMap(c -> toInt64(ifNull(c > 0.5, 0)), al_00000017) AS al_0018, arrayMap(c -> toInt64(ifNull(c < (-0.5), 0)), al_00000017) AS al_000019, arrayFilter(e -> (((e.2) != 0) OR ((e.3) != 0) OR ((e.1) = toDate32('2020-01-01'))), arrayZip(al_00014, arrayPopFront(arrayDifference(arrayPushFront(al_0018, 0))), arrayPopFront(arrayDifference(arrayPushFront(al_000019, 0))))) AS al_0000020
        FROM cte_00002
        ARRAY JOIN [30] AS al_0000008),

    cte_000000004 AS (SELECT cte_000000000003.col_1 AS col_1, sumMap(arrayMap(e -> tuple(cte_000000000003.al_00001, cte_000000000003.col_000009, cte_000000000003.col_000003, cte_000000000003.col_00000004, cte_000000000003.al_000000002, e.1), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 30, e.2, 0), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 30, e.3, 0), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 60, e.2, 0), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 60, e.3, 0), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 90, e.2, 0), cte_000000000003.al_0000020), arrayMap(e -> if(cte_000000000003.al_0000008 = 90, e.3, 0), cte_000000000003.al_0000020), arrayMap(e -> toInt64(1), cte_000000000003.al_0000020)) AS al_00000000021
        FROM cte_000000000003
        GROUP BY cte_000000000003.col_1),

    cte_000005 AS (SELECT tbl_002.col_000015 AS col_000015, tbl_002.col_0000016 AS col_0000016, sumMap(cte_000000004.al_00000000021) AS al_000000022
        FROM cte_000000004
        INNER JOIN tbl_002 ON tbl_002.col_1 = cte_000000004.col_1
        GROUP BY tbl_002.col_000015, tbl_002.col_0000016),

    cte_000000000000006 AS (SELECT cte_000005.col_000015 AS col_000015, cte_000005.col_0000016 AS col_0000016, tupleElement(cte_000005.al_000000022, 1) AS al_0000023, arrayMap((k, i) -> ((i = 1) OR ((k.1, k.2, k.3, k.5) != ((al_0000023[i - 1]).1, (al_0000023[i - 1]).2, (al_0000023[i - 1]).3, (al_0000023[i - 1]).5))), al_0000023, arrayEnumerate(al_0000023)) AS al_000000000024, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 2), al_000000000024))) AS al_25, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 3), al_000000000024))) AS al_0026, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 4), al_000000000024))) AS al_27, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 5), al_000000000024))) AS al_0028, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 6), al_000000000024))) AS al_29, arrayFlatten(arrayMap(a -> arrayCumSum(a), arraySplit((x, s) -> s, tupleElement(cte_000005.al_000000022, 7), al_000000000024))) AS al_0030, arrayFilter(i -> ((al_000000000024[i]) OR ((al_25[i], al_0026[i], al_27[i], al_0028[i], al_29[i], al_0030[i]) != (al_25[i - 1], al_0026[i - 1], al_27[i - 1], al_0028[i - 1], al_29[i - 1], al_0030[i - 1]))), arrayEnumerate(al_0000023)) AS al_31, arrayMap((i, j) -> tuple((al_0000023[i]).1, (al_0000023[i]).2, (al_0000023[i]).3, (al_0000023[i]).4, (al_0000023[i]).5, (al_0000023[i]).6, if((j = length(al_31)) OR (al_000000000024[al_31[j + 1]]), toDate32('2020-12-31') + 1, (al_0000023[al_31[j + 1]]).6), al_25[i], al_0026[i], al_27[i], al_0028[i], al_29[i], al_0030[i]), al_31, arrayEnumerate(al_31)) AS al_000032
        FROM cte_000005)
    SELECT tupleElement(al_000000047, 3) AS col_000003, tupleElement(al_000000047, 4) AS col_00000004, tupleElement(al_000000047, 5) AS al_000000002, tupleElement(al_000000047, 2) AS col_000009, tupleElement(al_000000047, 1) AS al_00001, tupleElement(al_000000047, 6) AS al_00033, tupleElement(al_000000047, 7) AS al_034, tupleElement(al_000000047, 8) AS al_000035, tupleElement(al_000000047, 9) AS al_00000036, if((al_000035 + al_00000036) > 0, ((al_000035 - al_00000036) / (al_000035 + al_00000036)) * 100, NULL) AS al_037, if(al_037 IS NULL, NULL, concat(printf('%+.0f', assumeNotNull(al_037)), '%', if((al_000035 + al_00000036) < 5, '*', ''))) AS al_00000038, tupleElement(al_000000047, 10) AS al_000039, tupleElement(al_000000047, 11) AS al_00000040, if((al_000039 + al_00000040) > 0, ((al_000039 - al_00000040) / (al_000039 + al_00000040)) * 100, NULL) AS al_041, if(al_041 IS NULL, NULL, concat(printf('%+.0f', assumeNotNull(al_041)), '%', if((al_000039 + al_00000040) < 5, '*', ''))) AS al_00000042, tupleElement(al_000000047, 12) AS al_000043, tupleElement(al_000000047, 13) AS al_00000044, if((al_000043 + al_00000044) > 0, ((al_000043 - al_00000044) / (al_000043 + al_00000044)) * 100, NULL) AS al_045, if(al_045 IS NULL, NULL, concat(printf('%+.0f', assumeNotNull(al_045)), '%', if((al_000043 + al_00000044) < 5, '*', ''))) AS al_00000046
        FROM cte_000000000000006
        ARRAY JOIN cte_000000000000006.al_000032 AS al_000000047
);

DROP TABLE tbl_00001;
DROP TABLE tbl_002;
