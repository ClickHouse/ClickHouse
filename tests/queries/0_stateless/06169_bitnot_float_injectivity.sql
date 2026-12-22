SET optimize_injective_functions_in_limit_by = 1;

-- The first two inputs both map to -2 after conversion to an integer.
SELECT id FROM values('id UInt8, k Float64', (1, 1.5), (2, 1.7), (3, 2.5))
ORDER BY id LIMIT 1 BY bitNot(k);

SELECT id FROM values('id UInt8, k Float32', (1, 1.5), (2, 1.7), (3, 2.5))
ORDER BY id LIMIT 1 BY bitNot(k);

SELECT id FROM values('id UInt8, k Nullable(Float64)', (1, 1.5), (2, 1.7), (3, NULL))
ORDER BY id LIMIT 1 BY bitNot(k);

SET optimize_injective_functions_in_group_by = 1;

SELECT count() FROM (SELECT bitNot(k) AS b FROM values('k Float64', 1.5, 1.7, 2.5) GROUP BY b);

SET optimize_injective_functions_inside_uniq = 1;

SELECT uniqExact(bitNot(k)) FROM values('k Float64', 1.5, 1.7, 2.5);
