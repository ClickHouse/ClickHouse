-- Tests that the sizes of the 'ssd_cache' dictionary layout are validated when the dictionary is loaded:
-- every size must be positive, the cache file and both RAM buffers must be whole numbers of blocks, the
-- write buffer must fit into the cache file, and the path must not be empty.
-- Behaviour source: docs/reference/statements/create/dictionary/layouts/ssd-cache.mdx, which defines
-- block_size as the elementary read block, file_size as the maximum size of the cache file,
-- read_buffer_size and write_buffer_size as RAM buffers in bytes, and path as the place of the cache file.
-- Dictionaries are loaded lazily, so the layout settings are read by SYSTEM RELOAD DICTIONARY, not by CREATE.
-- A bare 0 and a negative integer are already refused while the DDL is turned into the layout configuration,
-- so the two non-positive values below are written as strings, which that layer accepts and passes through.

-- Case: max_partitions_count is zero
CREATE DICTIONARY dict_partitions_zero (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(MAX_PARTITIONS_COUNT '0')) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_partitions_zero; -- { serverError BAD_ARGUMENTS }

-- Case: file_size is negative
CREATE DICTIONARY dict_file_size_negative (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(FILE_SIZE '-4096')) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_file_size_negative; -- { serverError BAD_ARGUMENTS }

-- Case: file_size is not a whole number of blocks
CREATE DICTIONARY dict_file_size_remainder (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 6000)) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_file_size_remainder; -- { serverError BAD_ARGUMENTS }

-- Case: read_buffer_size is not a whole number of blocks
CREATE DICTIONARY dict_read_buffer_remainder (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 8192 READ_BUFFER_SIZE 5000)) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_read_buffer_remainder; -- { serverError BAD_ARGUMENTS }

-- Case: write_buffer_size is not a whole number of blocks
CREATE DICTIONARY dict_write_buffer_remainder (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 8192 READ_BUFFER_SIZE 8192 WRITE_BUFFER_SIZE 5000))
    LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_write_buffer_remainder; -- { serverError BAD_ARGUMENTS }

-- The write buffer is flushed into the cache file, so it can never be larger than the whole file:
-- max_partitions_count * file_size = 2 * 4096 bytes here, and the write buffer asks for 12288 bytes.
-- Case: write_buffer_size is larger than the cache file
CREATE DICTIONARY dict_write_buffer_over_capacity (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 4096 MAX_PARTITIONS_COUNT 2
        READ_BUFFER_SIZE 4096 WRITE_BUFFER_SIZE 12288)) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_write_buffer_over_capacity; -- { serverError BAD_ARGUMENTS }

-- 4 * 9223372036854771712 does not fit into a 64 bit size, so the capacity of the cache file is unknown and
-- the comparison with write_buffer_size is skipped. The empty path is still rejected.
-- Case: path is empty
CREATE DICTIONARY dict_path_empty (col Int64 DEFAULT 0) PRIMARY KEY col
    SOURCE(NULL()) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 9223372036854771712 MAX_PARTITIONS_COUNT 4
        READ_BUFFER_SIZE 4096 WRITE_BUFFER_SIZE 4096 PATH '')) LIFETIME(0);
SYSTEM RELOAD DICTIONARY dict_path_empty; -- { serverError BAD_ARGUMENTS }

SELECT count() FROM system.dictionaries WHERE database = currentDatabase() AND status = 'LOADED';

DROP DICTIONARY dict_partitions_zero;
DROP DICTIONARY dict_file_size_negative;
DROP DICTIONARY dict_file_size_remainder;
DROP DICTIONARY dict_read_buffer_remainder;
DROP DICTIONARY dict_write_buffer_remainder;
DROP DICTIONARY dict_write_buffer_over_capacity;
DROP DICTIONARY dict_path_empty;
