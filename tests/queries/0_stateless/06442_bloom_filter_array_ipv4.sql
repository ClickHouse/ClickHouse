CREATE TABLE test_array_ip
(
    a Array(UInt32),
    INDEX bf a TYPE bloom_filter(0.001) GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO test_array_ip VALUES ([1]), ([2, 3]), ([]);

-- Array comparisons can cast IPv4 to UInt32 even when field conversion for the index cannot.
SELECT count() FROM test_array_ip WHERE hasAll(a, [toIPv4('0.0.0.1')]) SETTINGS use_skip_indexes = 0;
SELECT count() FROM test_array_ip WHERE hasAll(a, [toIPv4('0.0.0.1')]) SETTINGS use_skip_indexes = 1;
SELECT count() FROM test_array_ip WHERE hasAny(a, [toIPv4('0.0.0.4'), toIPv4('0.0.0.3')]) SETTINGS use_skip_indexes = 1;
SELECT count() FROM test_array_ip WHERE hasAny(a, [toUInt32(1), toUInt32(3)]) SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'bf';

DROP TABLE test_array_ip;
