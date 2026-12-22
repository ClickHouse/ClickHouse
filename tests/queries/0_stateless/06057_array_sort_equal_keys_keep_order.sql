-- arraySort and arrayReverseSort by a lambda keep the order of unequal elements for which the lambda returns equal values.
-- Most arrays are long, so that they are not sorted by an insertion sort, which keeps that order anyway.

SELECT arraySort(x -> x % 2, [5, 2, 3, 4, 1]), arrayReverseSort(x -> x % 2, [5, 2, 3, 4, 1]);

-- Keys of numbers, of nullable numbers, strings, nullable strings, fixed strings, a constant, a tuple and a nullable IPv4
-- (each takes another comparator), against the stable order built with arrayFilter.
WITH arrayMap(i -> (i * 7919 + number) % 1000, range(1000)) AS arr,
    arrayConcat(arrayFilter(x -> x % 3 = 0, arr), arrayFilter(x -> x % 3 = 1, arr), arrayFilter(x -> x % 3 = 2, arr)) AS up,
    arrayConcat(arrayFilter(x -> x % 3 = 2, arr), arrayFilter(x -> x % 3 = 1, arr), arrayFilter(x -> x % 3 = 0, arr)) AS down,
    arrayConcat(arrayFilter(x -> x % 5 != 0 AND x % 3 = 0, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 1, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 2, arr), arrayFilter(x -> x % 5 = 0, arr)) AS up_nulls,
    arrayConcat(arrayFilter(x -> x % 5 != 0 AND x % 3 = 2, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 1, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 0, arr), arrayFilter(x -> x % 5 = 0, arr)) AS down_nulls
SELECT
    arraySort(x -> x % 3, arr) = up, arrayReverseSort(x -> x % 3, arr) = down,
    arraySort((x, y) -> y, arr, arrayMap(x -> x % 3, arr)) = up,
    arraySort(x -> if(x % 5 = 0, NULL, x % 3), arr) = up_nulls, arrayReverseSort(x -> if(x % 5 = 0, NULL, x % 3), arr) = down_nulls,
    arraySort(x -> toString(x % 3), arr) = up, arrayReverseSort(x -> toString(x % 3), arr) = down,
    arraySort(x -> if(x % 5 = 0, NULL, toString(x % 3)), arr) = up_nulls,
    arraySort(x -> toFixedString(toString(x % 3), 1), arr) = up,
    arraySort(x -> 0, arr) = arr,
    arraySort(x -> (x % 3, 'a'), arr) = up,
    arraySort(x -> if(x % 5 = 0, NULL, toIPv4(toUInt32(x % 3))), arr) = up_nulls,
    mapKeys(mapSort((k, v) -> v, mapFromArrays(arr, arrayMap(x -> x % 3, arr)))) = up,
    mapKeys(mapReverseSort((k, v) -> v, mapFromArrays(arr, arrayMap(x -> x % 3, arr)))) = down
FROM numbers(5);

-- Short arrays of numeric keys, which are sorted by a comparison that orders the ties by position.
WITH arrayMap(i -> (i * 7919 + number) % 1000, range(60)) AS arr,
    arrayConcat(arrayFilter(x -> x % 3 = 0, arr), arrayFilter(x -> x % 3 = 1, arr), arrayFilter(x -> x % 3 = 2, arr)) AS up,
    arrayConcat(arrayFilter(x -> x % 3 = 2, arr), arrayFilter(x -> x % 3 = 1, arr), arrayFilter(x -> x % 3 = 0, arr)) AS down,
    arrayConcat(arrayFilter(x -> x % 5 != 0 AND x % 3 = 0, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 1, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 2, arr), arrayFilter(x -> x % 5 = 0, arr)) AS up_nulls,
    arrayConcat(arrayFilter(x -> x % 5 != 0 AND x % 3 = 2, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 1, arr), arrayFilter(x -> x % 5 != 0 AND x % 3 = 0, arr), arrayFilter(x -> x % 5 = 0, arr)) AS down_nulls
SELECT
    arraySort(x -> x % 3, arr) = up, arrayReverseSort(x -> x % 3, arr) = down,
    arraySort(x -> if(x % 5 = 0, NULL, x % 3), arr) = up_nulls, arrayReverseSort(x -> if(x % 5 = 0, NULL, x % 3), arr) = down_nulls,
    arraySort(x -> 0, arr) = arr
FROM numbers(5);

-- A sorting key that sorts by such a lambda: the merge evaluates the key again and must get the same arrays.
DROP TABLE IF EXISTS t_array_sort_equal_keys;
CREATE TABLE t_array_sort_equal_keys (arr Array(UInt8)) ENGINE = MergeTree ORDER BY arraySort(x -> 0, arr);
INSERT INTO t_array_sort_equal_keys SELECT arrayMap(i -> toUInt8((number + i) % 5 != 0), range(10)) FROM numbers(1000);
INSERT INTO t_array_sort_equal_keys SELECT arrayMap(i -> toUInt8((number + i) % 3 != 0), range(10)) FROM numbers(1000);
OPTIMIZE TABLE t_array_sort_equal_keys FINAL;
SELECT count(), countIf(arr = [1, 1, 1, 1, 0, 1, 1, 1, 1, 0]) FROM t_array_sort_equal_keys;
SELECT count() FROM t_array_sort_equal_keys WHERE arraySort(x -> 0, arr) = [1, 1, 1, 1, 0, 1, 1, 1, 1, 0];
DROP TABLE t_array_sort_equal_keys;
