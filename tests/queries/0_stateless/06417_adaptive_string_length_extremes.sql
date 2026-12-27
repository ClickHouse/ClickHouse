DROP TABLE IF EXISTS string_extremes;
SET max_threads = 1, max_block_size = 768, preferred_block_size_bytes = 0;
SET optimize_min_max_from_files = 1, use_columns_cache = 0, enable_parallel_replicas = 0;

CREATE TABLE string_extremes (i UInt64, s String, sparse String)
ENGINE = MergeTree ORDER BY i
SETTINGS index_granularity = 256, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '',
    ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types',
    string_serialization_version = 'adaptive';

-- The first granule defines lengths [1, 2]. The second uses IDs [0, 2] and introduces the longest
-- string. The last uses IDs [0, 1, 3], so its two-bit codes do not cover the whole dictionary.
-- The first sparse granule stores 16 positions. Its first row is empty, so `'Paris'` has ID 1.
-- The next two use bitmaps. Only these granules contain the longest string, `'London'`.
INSERT INTO string_extremes
SELECT number, repeat('x', multiIf(number < 256, 1 + number % 2, number < 512, 1 + 3 * (number % 2), 1 + number % 3)),
       if(number < 256, if(number % 16 = 1, 'Paris', ''),
          multiIf(number % 4 != 1, '', number % 8 = 1, 'Paris', 'London'))
FROM numbers(768);

SELECT min(s.size), max(s.size), min(sparse.size), max(sparse.size) FROM string_extremes;

-- Filtering by row number requires the original lengths, even when only extrema are requested.
SELECT min(s.size), max(s.size), min(sparse.size), max(sparse.size)
FROM string_extremes WHERE i < 512 AND i % 16 = 1;

DROP TABLE string_extremes;
