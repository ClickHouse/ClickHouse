-- https://github.com/ClickHouse/ClickHouse/issues/143323
-- `avg` of an integer `plus` or `minus` must not move it out to the `Float64` result, where it is not exact.

SET optimize_arithmetic_operations_in_aggregate_functions = 1;

SELECT avg((number + 1000000000000000000) - 1000000000000000000) FROM numbers(3);
SELECT avg(1000000000000000000 - (number + 1000000000000000000)) FROM numbers(3);
SELECT avg((toNullable(number) + 1000000000000000000) - 1000000000000000000) FROM numbers(3);
