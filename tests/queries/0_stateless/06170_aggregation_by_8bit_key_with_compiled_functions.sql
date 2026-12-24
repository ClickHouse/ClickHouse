-- With several aggregate functions, the blocks with a key of 8 bits are aggregated by the compiled functions
-- instead of the lookup tables of the functions, unless the same key repeats in many consecutive rows.
-- The choice is made for every block by the number of the compiled functions and by the runs of equal keys.
-- Every query prints one line: the number of groups and a checksum of the groups.

SET compile_aggregate_expressions = 1;
SET min_count_to_compile_aggregate_expression = 0;
SET max_block_size = 8192;
SET max_threads = 2;

-- Random keys.
SELECT 1, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 2, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, count(), sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 3, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, count(), sum(number), min(number), max(number), avg(number) FROM numbers(100000) GROUP BY k);
SELECT 4, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, sumIf(number, number % 3 = 0), countIf(number % 5 = 1), maxIf(number, number % 7 = 3) FROM numbers(100000) GROUP BY k);
SELECT 5, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, sum(if(number % 7 = 0, NULL, number)), max(toNullable(number)), count(if(number % 4 = 0, NULL, number)) FROM numbers(100000) GROUP BY k);
SELECT 6, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, sum(number), max(number), uniqExact(number % 100) FROM numbers(100000) GROUP BY k);
SELECT 7, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(cityHash64(number) % 37) AS k, sum(number), max(number), sumArray([number, 1]) FROM numbers(100000) GROUP BY k);

-- Random signed keys.
SELECT 8, count(), sum(cityHash64(*)) FROM (SELECT toInt8(cityHash64(number) % 50 - 25) AS k, count(), sum(number) FROM numbers(100000) GROUP BY k);
SELECT 9, count(), sum(cityHash64(*)) FROM (SELECT toInt8(cityHash64(number) % 50 - 25) AS k, sum(number), sum(number % 10), sum(number % 100), sum(toInt32(number) - 50000) FROM numbers(100000) GROUP BY k);
SELECT 10, count(), sum(cityHash64(*)) FROM (SELECT toInt8(cityHash64(number) % 50 - 25) AS k, sum(if(number % 7 = 0, NULL, number)), max(toNullable(number)), count(if(number % 4 = 0, NULL, number)) FROM numbers(100000) GROUP BY k);

-- Runs of 20 equal keys: two functions stay in the lookup tables.
SELECT 11, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 20) % 11) AS k, count(), sum(number) FROM numbers(100000) GROUP BY k);
SELECT 12, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 20) % 11) AS k, count(), sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 13, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 20) % 11) AS k, sum(number), sum(number % 10), sum(number % 100), sum(toInt32(number) - 50000) FROM numbers(100000) GROUP BY k);
SELECT 14, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 20) % 11) AS k, sumIf(number, number % 3 = 0), countIf(number % 5 = 1), maxIf(number, number % 7 = 3) FROM numbers(100000) GROUP BY k);

-- Runs of 3000 equal keys: two and three functions stay in the lookup tables.
SELECT 15, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 3000) % 11) AS k, sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 16, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 3000) % 11) AS k, count(), sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 17, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intDiv(number, 3000) % 11) AS k, count(), sum(number), min(number), max(number), avg(number) FROM numbers(100000) GROUP BY k);

-- Random keys in some blocks and long runs in the others: the states of a key are updated in both ways.
SELECT 18, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(if(number % 20000 < 10000, cityHash64(number) % 37, intDiv(number, 5000))) AS k, count(), sum(number) FROM numbers(100000) GROUP BY k);
SELECT 19, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(if(number % 20000 < 10000, cityHash64(number) % 37, intDiv(number, 5000))) AS k, count(), sum(number), max(number) FROM numbers(100000) GROUP BY k);
SELECT 20, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(if(number % 20000 < 10000, cityHash64(number) % 37, intDiv(number, 5000))) AS k, count(), sum(number), min(number), max(number), avg(number) FROM numbers(100000) GROUP BY k);
SELECT 21, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(if(number % 20000 < 10000, cityHash64(number) % 37, intDiv(number, 5000))) AS k, sum(if(number % 7 = 0, NULL, number)), max(toNullable(number)), count(if(number % 4 = 0, NULL, number)) FROM numbers(100000) GROUP BY k);
SELECT 22, count(), sum(cityHash64(*)) FROM (SELECT toUInt8(if(number % 20000 < 10000, cityHash64(number) % 37, intDiv(number, 5000))) AS k, sum(number), max(number), uniqExact(number % 100) FROM numbers(100000) GROUP BY k);
