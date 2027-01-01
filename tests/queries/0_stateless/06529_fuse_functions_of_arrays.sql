-- Tags: no-fasttest
-- no-fasttest: needs the tensor library

-- With `fuse_tensor_functions_of_arrays`, functions of columns of `Array` are one graph if all rows of a block have arrays of the same size.

SET fuse_tensor_functions = 1, enable_analyzer = 1;

DROP TABLE IF EXISTS arrays;
CREATE TABLE arrays (id UInt32, k UInt8, a Array(Float32), b Array(Float32), m Array(Array(Float32)), d Array(Float64)) ENGINE = Memory;
-- The same sizes, different sizes in the rows of a block, empty arrays, and different sizes of the inner arrays.
INSERT INTO arrays SELECT number, 1, arrayMap(x -> x + number, range(4)), arrayMap(x -> x * 2, range(4)), [[1, 2], [3, number]], [number, 0.1] FROM numbers(3);
INSERT INTO arrays SELECT number, 2, arrayMap(x -> x + number, range(number + 1)), arrayMap(x -> x * 2, range(number + 1)), [[1, 2], [3]], range(number) FROM numbers(3);
INSERT INTO arrays SELECT number, 3, [], [], [], [] FROM numbers(3);
INSERT INTO arrays SELECT number, 4, range(6), range(6), [[number, 1, 2]], [0.1, 0.2, 0.3] FROM numbers(3);

SELECT 'without';
SELECT k, id, arraySum(x -> x * x, arrayMap((x, y) -> x - y, a, b)) AS s, arrayMax(arrayMap(x -> x * 2, a)) AS mx, arrayMap(r -> arraySum(arrayMap(x -> x * 2, r)), m) AS rows, arraySum(arrayMap(x -> x * 2, d)) AS ds
FROM arrays ORDER BY k, id SETTINGS fuse_tensor_functions_of_arrays = 0, max_threads = 1;
SELECT 'with';
SELECT k, id, arraySum(x -> x * x, arrayMap((x, y) -> x - y, a, b)) AS s, arrayMax(arrayMap(x -> x * 2, a)) AS mx, arrayMap(r -> arraySum(arrayMap(x -> x * 2, r)), m) AS rows, arraySum(arrayMap(x -> x * 2, d)) AS ds
FROM arrays ORDER BY k, id SETTINGS fuse_tensor_functions_of_arrays = 1, max_threads = 1;

SELECT 'different sizes of two arrays are an error in both cases';
SELECT arraySum(arrayMap((x, y) -> x - y, arrayMap(x -> x * 2, a), arrayPushBack(b, 1))) FROM arrays WHERE k = 1 SETTINGS fuse_tensor_functions_of_arrays = 0; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT arraySum(arrayMap((x, y) -> x - y, arrayMap(x -> x * 2, a), arrayPushBack(b, 1))) FROM arrays WHERE k = 1 SETTINGS fuse_tensor_functions_of_arrays = 1; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

SELECT 'number of graphs';
SET fuse_tensor_functions_of_arrays = 0;
SELECT countIf(explain LIKE '%Tensor graph%') FROM (EXPLAIN SELECT arraySum(arrayMap(x -> x * 2, a)) FROM arrays);
SET fuse_tensor_functions_of_arrays = 1;
SELECT countIf(explain LIKE '%Tensor graph%') FROM (EXPLAIN SELECT arraySum(arrayMap(x -> x * 2, a)) FROM arrays);

DROP TABLE arrays;
