-- Reading a MergeTree part with O_DIRECT must return the same rows and the same decoded values as
-- a cached read. With O_DIRECT the part reader rounds every out-of-buffer seek down to the
-- 4096-byte block and skips the remainder (ReadBufferFromFileDescriptor::seek), so a granule in
-- the middle of a part must still decode to exactly the rows that the primary key selected.
-- Expected behaviour: src/Core/Settings.cpp, min_bytes_to_use_direct_io -- "If the total storage
-- volume of all the data to be read exceeds min_bytes_to_use_direct_io bytes, then ClickHouse
-- reads the data from the storage disk with the O_DIRECT option."

DROP TABLE IF EXISTS t_direct_io_seek;

-- The part must stay in full storage: a packed part is read through PackedFilesReader, which clears
-- direct_io_threshold (src/IO/PackedFilesReader.cpp), so O_DIRECT would be off whatever
-- min_bytes_to_use_direct_io says. index_granularity_bytes = 0 already forces {Wide, Full}
-- (canUsePolymorphicParts is false without adaptive granularity); min_bytes_for_full_part_storage = 0
-- pins it a second time, so no randomized threshold can turn the part into packed storage.
CREATE TABLE t_direct_io_seek (k UInt64, s String)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
         min_bytes_for_full_part_storage = 0,
         min_compress_block_size = 65536, max_compress_block_size = 1048576;

INSERT INTO t_direct_io_seek SELECT number, toString(number) FROM numbers(300000);

-- The primary key selects a single granule in the middle of the part, so every column is read
-- after a seek to a mark that is neither at the start of the file nor aligned to 4096 bytes.
-- 'pread' keeps the read on ReadBufferFromFileDescriptor instead of the asynchronous buffer.
-- Every cache that could answer the read above the descriptor is off, so the result can only come
-- from the file: use_uncompressed_cache, use_page_cache_for_local_disks (whose
-- CachedInMemoryReadBufferFromFile would round the seek to page_cache_block_size) and
-- use_columns_cache (which would let the second query reuse the columns of the first).
SELECT count(), min(k), max(k), countIf(toUInt64(s) = k)
FROM t_direct_io_seek
WHERE k BETWEEN 200000 AND 200010
SETTINGS min_bytes_to_use_direct_io = 1, local_filesystem_read_method = 'pread',
         use_uncompressed_cache = 0, use_page_cache_for_local_disks = 0, use_columns_cache = 0,
         enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 0,
         max_threads = 1, optimize_use_implicit_projections = 0;

-- The same read with 'read', where the buffer reaches the mark with lseek instead of pread.
SELECT count(), min(k), max(k), countIf(toUInt64(s) = k)
FROM t_direct_io_seek
WHERE k BETWEEN 200000 AND 200010
SETTINGS min_bytes_to_use_direct_io = 1, local_filesystem_read_method = 'read',
         use_uncompressed_cache = 0, use_page_cache_for_local_disks = 0, use_columns_cache = 0,
         enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 0,
         max_threads = 1, optimize_use_implicit_projections = 0;

DROP TABLE t_direct_io_seek;
