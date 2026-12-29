-- The memory reserved for a batch of values was extrapolated from the values read so far:
-- after a couple of values of several megabytes, a batch of thousands of values expected gigabytes.

DROP TABLE IF EXISTS t_long_values;
CREATE TABLE t_long_values (n UInt64, l UInt64, s String) ENGINE = MergeTree ORDER BY n
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;

INSERT INTO t_long_values SELECT number, 9000000, repeat(randomString(9), 1000000) FROM numbers(2);
INSERT INTO t_long_values SELECT number, 9000000, repeat(randomString(9), 1000000) FROM numbers(2);
INSERT INTO t_long_values SELECT number % 2, number % 10, randomString(number % 10) FROM numbers(100000);
OPTIMIZE TABLE t_long_values FINAL;

SELECT sum(l = length(s)) FROM t_long_values
SETTINGS max_threads = 1, optimize_functions_to_subcolumns = 0, deduplicate_strings_on_read = 1,
    deduplicate_strings_on_read_min_compression_ratio = 0, deduplicate_strings_on_read_unconditionally = 1,
    max_memory_usage = '1Gi';

DROP TABLE t_long_values;
