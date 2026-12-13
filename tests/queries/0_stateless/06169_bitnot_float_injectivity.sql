SET optimize_injective_functions_in_limit_by = 1;

-- The first two inputs both map to -2 after conversion to an integer.
SELECT id FROM values('id UInt8, k Float64', (1, 1.5), (2, 1.7), (3, 2.5))
ORDER BY id LIMIT 1 BY bitNot(k);

SELECT id FROM values('id UInt8, k Float32', (1, 1.5), (2, 1.7), (3, 2.5))
ORDER BY id LIMIT 1 BY bitNot(k);

SELECT id FROM values('id UInt8, k Nullable(Float64)', (1, 1.5), (2, 1.7), (3, NULL))
ORDER BY id LIMIT 1 BY bitNot(k);
