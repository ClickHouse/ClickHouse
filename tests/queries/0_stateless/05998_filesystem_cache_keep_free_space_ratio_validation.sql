-- Tags: no-fasttest

DROP TABLE IF EXISTS test;

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation',
                     keep_free_space_size_ratio = 1.5, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation',
                     keep_free_space_size_ratio = -0.1, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation',
                     keep_free_space_elements_ratio = 1.5, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation',
                     keep_free_space_elements_ratio = -0.1, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

-- `check_cache_probability` must be in range [0, 1].
CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'LRU',
                     check_cache_probability = 1.5, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'LRU',
                     check_cache_probability = -0.1, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

-- `split_cache_ratio` must be in range (0, 1) with `use_split_cache`.
-- The `LRU` policy is used, because an SLRU policy rejects an empty part by its queue sizes.
CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'LRU', use_split_cache = 1,
                     split_cache_ratio = 0, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'LRU', use_split_cache = 1,
                     split_cache_ratio = 1, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'LRU', use_split_cache = 1,
                     split_cache_ratio = 1.5, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

-- `slru_size_ratio` must be in range (0, 1) with an SLRU policy.
CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'SLRU',
                     slru_size_ratio = 0, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'SLRU',
                     slru_size_ratio = 1, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}

CREATE TABLE test (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(type = cache, max_size = '1Mi', max_file_segment_size = '64Ki', boundary_alignment = '64Ki',
                     path = 'keep_free_space_ratio_validation', cache_policy = 'SLRU',
                     slru_size_ratio = 1.5, disk = 'local_disk'); -- {serverError BAD_ARGUMENTS}
