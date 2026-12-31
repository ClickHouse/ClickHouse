SET allow_experimental_fixed_array_type = 1;

SELECT 'types';
SELECT toTypeName([[1, 2, 3], [4, 5, 6]]::FixedArray('y' = 2, 'x' = 3, UInt8));
SELECT toTypeName([[1, 2, 3], [4, 5, 6]]::FixedArray('y' = 2, 3, UInt8));
SELECT toTypeName([[1, 2, 3], [4, 5, 6]]::FixedArray('y' = 2, FixedArray('it''s' = 3, UInt8)));
SELECT [1]::FixedArray('' = 1, UInt8); -- { serverError UNEXPECTED_AST_STRUCTURE }
SELECT [1]::FixedArray(1 = 1, UInt8); -- { serverError UNEXPECTED_AST_STRUCTURE }
SELECT [[1]]::FixedArray('x' = 1, 'x' = 1, UInt8); -- { serverError BAD_ARGUMENTS }

SELECT 'subscripts';
DROP TABLE IF EXISTS images;
CREATE TABLE images (id UInt8, image FixedArray('y' = 2, 'x' = 3, 'color' = 2, UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO images SELECT number, [[[1, 2], [3, 4], [5, 6]], [[7, 8], [9, 10], [11, 12 + number]]] FROM numbers(2);
SHOW CREATE TABLE images FORMAT TSVRaw;
SELECT image['y' = 2, 'x' = 3] AS pixel, toTypeName(pixel) FROM images ORDER BY id;
SELECT image['x' = 3, 'y' = 2] AS pixel, toTypeName(pixel) FROM images ORDER BY id;
SELECT image['color' = 1] AS red, toTypeName(red) FROM images ORDER BY id;
SELECT image['x' = 1] AS line, toTypeName(line) FROM images ORDER BY id;
SELECT image['color' = 2, 'x' = id + 2, 'y' = -1] AS number, toTypeName(number) FROM images ORDER BY id;
SELECT image[2]['x' = 3] AS pixel FROM images ORDER BY id;
SELECT id FROM images WHERE image['y' = 2, 'x' = 3, 'color' = 2] = 13;
SELECT image['z' = 1] FROM images; -- { serverError BAD_ARGUMENTS }
SELECT image['x' = 1]['x' = 1] FROM images; -- { serverError BAD_ARGUMENTS }

SELECT 'other functions';
SELECT toTypeName(arrayMap(r -> r, image)) FROM images LIMIT 1;
SELECT toTypeName(if(id = 1, image, image)) FROM images LIMIT 1;
SELECT einsum('yxc->xyc', image) AS transposed, toTypeName(transposed) FROM images ORDER BY id LIMIT 1;
SELECT image::FixedArray('row' = 2, 'column' = 3, 2, UInt16) = image FROM images;
SELECT toTypeName([1, 2]::FixedArray('x' = 2, UInt8)) UNION ALL SELECT toTypeName(x) FROM (SELECT [1, 2]::FixedArray('x' = 2, UInt8) AS x UNION ALL SELECT [1, 2]::FixedArray('y' = 2, UInt8)) ORDER BY ALL;

SELECT 'dot product';
WITH [[1, 2], [3, 4]]::FixedArray('row' = 2, 'k' = 2, Float32) AS a, [[1, 0], [1, 1]]::FixedArray('k' = 2, 'column' = 2, Float32) AS b
SELECT dotProduct(a, b) AS product, toTypeName(product), dotProduct(a, a) AS all_dimensions, arrayDotProduct(b, a) = einsum('kc,rk->cr', b, a);
SELECT dotProduct([1, 2]::FixedArray('x' = 2, Float32), [3, 4]::FixedArray('x' = 2, Float32));
SELECT dotProduct([1, 2]::FixedArray('x' = 2, Float32), [3, 4]::FixedArray('y' = 2, Float32)); -- { serverError BAD_ARGUMENTS }
SELECT dotProduct([1, 2]::FixedArray('x' = 2, Float32), [3, 4, 5]::FixedArray('x' = 3, Float32)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

SELECT 'binary encoding of the type';
SELECT image::Dynamic AS value, dynamicType(value) FROM images ORDER BY id LIMIT 1;

DROP TABLE images;
