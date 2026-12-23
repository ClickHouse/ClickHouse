DROP TABLE IF EXISTS string_granules;
SET force_primary_key_reverse_order = 0, use_columns_cache = 0, apply_string_filters_during_scan = 1;

CREATE TABLE string_granules
(
    i UInt64,
    city String,
    code String,
    sparse_value String,
    key String
)
ENGINE = MergeTree ORDER BY i
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 1024,
    index_granularity_bytes = 0, min_compress_block_size = 1024, max_compress_block_size = 4096,
    ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types',
    string_serialization_version = 'adaptive';

-- The first dictionary spans compressed blocks. Later granules share it, then switch to direct
-- strings. The last partial granule has a different set of keys.
INSERT INTO string_granules
SELECT number,
    multiIf(number < 6144, concat(repeat('x', 160), toString(number % 64)),
            number < 9216, concat('id', toString(number)), toString(number % 3)),
    if(number < 6144, toString(number % 7), if(number % 19 = 0, 'bad', toString(number % 7))),
    if(number % 193 = 0, concat('a', char(0), toString(number)), ''),
    arrayElement(['', 'a', repeat('b', 64), repeat('b', 65), repeat(char(255), 65)], 1 + (number DIV 1024) % 5)
FROM numbers(10401);

SELECT count(), countIf(city != multiIf(i < 6144, concat(repeat('x', 160), toString(i % 64)),
                                       i < 9216, concat('id', toString(i)), toString(i % 3))),
       countIf(sparse_value != if(i % 193 = 0, concat('a', char(0), toString(i)), ''))
FROM string_granules SETTINGS max_block_size = 317;

-- An unused key introduced in a later granule cannot cause a conversion exception.
SELECT countIf(toUInt64(code) != i % 7) FROM string_granules PREWHERE i < 6144;

SELECT i, city.size, length(concat(city, '')), hex(sparse_value), sparse_value.size
FROM string_granules WHERE i IN (0, 1024, 3088, 5121, 6144, 9216, 10400)
ORDER BY i SETTINGS max_block_size = 17;

SELECT sum(city.size), sum(sparse_value.size), sum(key.size) FROM string_granules;

-- The first two constant runs can use a smaller dictionary. Further runs reuse the shared keys.
SELECT countIf(key != arrayElement(['', 'a', repeat('b', 64), repeat('b', 65), repeat(char(255), 65)], 1 + (i DIV 1024) % 5))
FROM string_granules SETTINGS max_threads = 1, max_block_size = 4096, preferred_block_size_bytes = 0;

-- A comparison can consume one bit of information per length. A second use needs the real length.
SELECT sum(city.size > 161), sum(notEmpty(sparse_value)), sum(empty(key)) FROM string_granules;
SELECT sum(i), sum(city.size) FROM string_granules PREWHERE city.size > 161 SETTINGS max_block_size = 317;

SELECT min(code), max(code), length(min(key)), length(max(key)) FROM string_granules;

-- The high prefix of 64 bytes can still match a longer string, including an all-0xff prefix.
SELECT count(), sum(i) FROM string_granules PREWHERE key > repeat('b', 64) SETTINGS max_block_size = 509;
SELECT count(), sum(i) FROM string_granules WHERE key > repeat(char(255), 64);
SELECT count(), sum(i) FROM string_granules PREWHERE empty(key) WHERE i % 3 = 1;
SELECT count(), sum(i) FROM string_granules PREWHERE key = 'a' AND city LIKE 'id%';

-- Rewriting just one column must preserve the format of the streams linked from the source part.
ALTER TABLE string_granules MODIFY SETTING string_serialization_version = 'with_size_stream';
ALTER TABLE string_granules UPDATE code = '42' WHERE i % 2 = 0 SETTINGS mutations_sync = 2;
INSERT INTO string_granules VALUES (10401, 'Rome', '7', '', 'z');
ALTER TABLE string_granules MODIFY SETTING string_serialization_version = 'adaptive';
OPTIMIZE TABLE string_granules FINAL;
SELECT count(), countIf(code = '42'), sum(city.size), sum(sparse_value.size), sum(key.size) FROM string_granules;
SELECT city, code, key FROM string_granules WHERE i = 10401;

DROP TABLE string_granules;
