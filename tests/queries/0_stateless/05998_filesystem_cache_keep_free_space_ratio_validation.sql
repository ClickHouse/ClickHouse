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
