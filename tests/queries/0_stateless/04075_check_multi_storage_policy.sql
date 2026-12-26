DROP TABLE IF EXISTS test_policy;

-- A duplicate is an error regardless of the order or validity of the values.
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'nonexistent_policy', storage_policy = 'default'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'default', storage_policy = 'nonexistent_policy'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'default', storage_policy = 'default'; -- { serverError BAD_ARGUMENTS }

-- The check also covers other settings, aliases and repeated resets to the default value.
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = 'nonexistent_disk', disk = 'default'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS index_granularity = 128, storage_policy = 'default', index_granularity = 256; -- { serverError BAD_ARGUMENTS }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, allow_experimental_block_number_column = 0; -- { serverError BAD_ARGUMENTS }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = DEFAULT, storage_policy = DEFAULT; -- { serverError BAD_ARGUMENTS }

CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'nonexistent_policy'; -- { serverError UNKNOWN_POLICY }
CREATE TABLE test_policy (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'default', index_granularity = 128;
DROP TABLE test_policy;
