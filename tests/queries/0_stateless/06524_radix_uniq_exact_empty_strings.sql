SET optimize_uniq_exact_radix_partitioning = 1, optimize_injective_functions_inside_uniq = 0, max_block_size = 1025;

-- The first string is nonempty. Short and long strings, including zero bytes, share the same character buffer.
SELECT uniqExact(if(number % 8 = 0, concat(toString(number), repeat('\0', number % 31)), ''))
FROM numbers(10001);

-- A mostly empty first batch followed by a dense tail, and the reverse.
SELECT uniqExact(if(number < 200, '', toString(number))) FROM numbers(1025);
SELECT uniqExact(if(number >= 200, '', toString(number))) FROM numbers(1025);

-- Every offset is zero. A block with only NULLs must still have no distinct strings.
SELECT uniqExact(if(number < 10000, '', toString(number))) FROM numbers(4097);
SELECT uniqExact(if(number < 10000, NULL, toString(number))) FROM numbers(4097);

-- The nested strings at the NULL positions must not contribute an empty string.
SELECT uniqExact(if(number % 8 = 0, toString(number), NULL)) FROM numbers(10001);
