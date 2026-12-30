-- Tests input_format_parquet_footer_read_size: when the setting is 0 (default) the v3 reader reads
-- a 64 KiB footer tail of a local file (and sizes it adaptively for other sources), and uses the
-- explicit value otherwise. Every value - the default, a huge fixed read that covers the whole
-- footer in one go, and a tiny fixed read that forces the second (metadata_size + 8 >
-- initial_read_size) read path - must produce identical, correct results.

-- Reset (randomized in CI): the queries without the setting check the default tail size, and an
-- explicit value would hide what `compatibility` sets.
SET input_format_parquet_footer_read_size = DEFAULT;

insert into function file(currentDatabase() || '_data_05025.parquet')
    select number as x, toString(number) as s from numbers(10000)
    settings engine_file_truncate_on_insert = 1;

-- Default (0): a local file, so a 64 KiB tail.
select count(), sum(x), min(s), max(s) from file(currentDatabase() || '_data_05025.parquet', auto, 'x UInt64, s String')
    settings input_format_parquet_footer_read_size = 0;

-- Explicit large read: footer certainly fits in the initial read.
select count(), sum(x), min(s), max(s) from file(currentDatabase() || '_data_05025.parquet', auto, 'x UInt64, s String')
    settings input_format_parquet_footer_read_size = 8388608;

-- Explicit tiny read: forces the second read to fetch the rest of the footer.
select count(), sum(x), min(s), max(s) from file(currentDatabase() || '_data_05025.parquet', auto, 'x UInt64, s String')
    settings input_format_parquet_footer_read_size = 16;

-- Explicit value larger than the file: clamped to the file size, still correct.
select count(), sum(x), min(s), max(s) from file(currentDatabase() || '_data_05025.parquet', auto, 'x UInt64, s String')
    settings input_format_parquet_footer_read_size = 1073741824;

-- Explicit value below the 8-byte trailer: bumped up to 8, no out-of-bounds read.
select count(), sum(x), min(s), max(s) from file(currentDatabase() || '_data_05025.parquet', auto, 'x UInt64, s String')
    settings input_format_parquet_footer_read_size = 1;

-- A local file larger than the adaptive minimum (128 KiB) reads a 64 KiB tail by default, the same as an
-- explicit 65536.
insert into function file(currentDatabase() || '_tail_a_05025.parquet')
    select cityHash64(number) as x from numbers(100000) settings engine_file_truncate_on_insert = 1;
insert into function file(currentDatabase() || '_tail_b_05025.parquet')
    select cityHash64(number) as x from numbers(100000) settings engine_file_truncate_on_insert = 1;
select count() from file(currentDatabase() || '_tail_a_05025.parquet', Parquet, 'x UInt64')
    settings input_format_parquet_footer_read_size = 0, storage_file_read_method = 'pread',
             optimize_count_from_files = 1, optimize_trivial_count_query = 1, log_comment = '05025_tail_default';
select count() from file(currentDatabase() || '_tail_b_05025.parquet', Parquet, 'x UInt64')
    settings input_format_parquet_footer_read_size = 65536, storage_file_read_method = 'pread',
             optimize_count_from_files = 1, optimize_trivial_count_query = 1, log_comment = '05025_tail_explicit';
system flush logs query_log;
select log_comment, ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] from system.query_log
where event_date >= yesterday() and current_database = currentDatabase() and type = 'QueryFinish'
      and log_comment like '05025_tail_%'
order by log_comment;

-- The bytes of the footer read before the footer are kept: the page index and the bloom filters written right before
-- it are served from them instead of being read again. One row group; every bloom filter, the page index and the footer
-- lie in the last 64 KiB, and the last column chunk is longer than that.
insert into function file(currentDatabase() || '_idx_05025.parquet')
    select number * 2 as k, repeat('x', 100) as w from numbers(20000)
    settings engine_file_truncate_on_insert = 1, output_format_parquet_write_page_index = 1, output_format_parquet_write_bloom_filter = 1,
             output_format_parquet_row_group_size = 1000000, output_format_parquet_row_group_size_bytes = 536870912,
             output_format_parquet_compression_method = 'none', output_format_parquet_max_dictionary_size = 0,
             output_format_parquet_data_page_size = 8192, output_format_parquet_batch_size = 1024,
             output_format_parquet_bloom_filter_bits_per_value = 10.5, output_format_parquet_bloom_filter_flush_threshold_bytes = 134217728,
             output_format_parquet_use_data_page_v2 = 0, output_format_parquet_use_alp_encoding = 0,
             output_format_parquet_parallel_encoding = 0, output_format_parquet_write_checksums = 0;
select num_row_groups,
       _size - (row_groups[1].file_offset + row_groups[1].total_compressed_size) <= 65536,
       row_groups[1].columns[2].total_compressed_size > 65536,
       row_groups[1].columns[1].bloom_filter_bytes > 0,
       _size > 2097152
from file(currentDatabase() || '_idx_05025.parquet', ParquetMetadata);

-- 24691 is absent and within [min, max]: the bloom filter prunes the row group, read from the footer read only.
select count() from file(currentDatabase() || '_idx_05025.parquet', Parquet, 'k UInt64, w String') where k = 24691
    settings input_format_parquet_footer_read_size = 0, log_comment = '05025_idx_bloom',
             use_parquet_metadata_cache = 0, storage_file_read_method = 'pread', max_threads = 1, input_format_parquet_filter_push_down = 1,
             input_format_parquet_bloom_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
             input_format_parquet_dictionary_filter_push_down = 0, input_format_parquet_local_file_min_bytes_for_seek = 8192,
             use_query_condition_cache = 0, use_columns_cache = 0;
-- The whole file in one read: only the last 2 MiB before the footer are kept, and they still hold the bloom filter.
select count() from file(currentDatabase() || '_idx_05025.parquet', Parquet, 'k UInt64, w String') where k = 24691
    settings input_format_parquet_footer_read_size = 1073741824, log_comment = '05025_idx_bloom_whole_file',
             use_parquet_metadata_cache = 0, storage_file_read_method = 'pread', max_threads = 1, input_format_parquet_filter_push_down = 1,
             input_format_parquet_bloom_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
             input_format_parquet_dictionary_filter_push_down = 0, input_format_parquet_local_file_min_bytes_for_seek = 8192,
             use_query_condition_cache = 0, use_columns_cache = 0;
-- The column index prunes the pages: only the selected pages are read after the footer.
select count() from file(currentDatabase() || '_idx_05025.parquet', Parquet, 'k UInt64, w String') where k between 5000 and 6000
    settings input_format_parquet_footer_read_size = 0, log_comment = '05025_idx_page_index',
             use_parquet_metadata_cache = 0, storage_file_read_method = 'pread', max_threads = 1, input_format_parquet_filter_push_down = 1,
             input_format_parquet_bloom_filter_push_down = 0, input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
             input_format_parquet_dictionary_filter_push_down = 0, input_format_parquet_local_file_min_bytes_for_seek = 8192,
             use_query_condition_cache = 0, use_columns_cache = 0;
system flush logs query_log;
select log_comment, ProfileEvents['ParquetPrefetcherReadRandomRead'], ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] = 65536
from system.query_log
where event_date >= yesterday() and current_database = currentDatabase() and type = 'QueryFinish'
      and log_comment like '05025_idx_%'
order by log_comment;

-- A read outside the kept bytes stops before them. One row group, columns k, s: the bloom filter of k starts before the
-- 64 KiB footer read, the bloom filter of s and the page index follow it, and the column chunk of s keeps the read of
-- k's bloom filter from reaching k's column chunk.
insert into function file(currentDatabase() || '_stop_05025.parquet')
    select number * 2 as k, concat(toString(number), repeat('y', 100)) as s from numbers(30000)
    settings engine_file_truncate_on_insert = 1, output_format_parquet_write_page_index = 1, output_format_parquet_write_bloom_filter = 1,
             output_format_parquet_row_group_size = 1000000, output_format_parquet_row_group_size_bytes = 536870912,
             output_format_parquet_compression_method = 'none', output_format_parquet_max_dictionary_size = 0,
             output_format_parquet_data_page_size = 1048576, output_format_parquet_batch_size = 1024,
             output_format_parquet_bloom_filter_bits_per_value = 10.5, output_format_parquet_bloom_filter_flush_threshold_bytes = 134217728,
             output_format_parquet_use_data_page_v2 = 0, output_format_parquet_use_alp_encoding = 0,
             output_format_parquet_parallel_encoding = 0, output_format_parquet_write_checksums = 0;
select num_row_groups = 1,
       _size - (row_groups[1].file_offset + row_groups[1].total_compressed_size) > 65536 + 16384,
       _size - (row_groups[1].file_offset + row_groups[1].total_compressed_size)
           - row_groups[1].columns[1].bloom_filter_bytes - row_groups[1].columns[2].bloom_filter_bytes <= 65536,
       row_groups[1].columns[2].bloom_filter_bytes < 1048576,
       row_groups[1].columns[2].total_compressed_size > 1048576,
       _size > 2097152,
       _size - (row_groups[1].file_offset + row_groups[1].total_compressed_size) < 2097152
from file(currentDatabase() || '_stop_05025.parquet', ParquetMetadata);

-- The read of k's bloom filter stops at the page index, which is served from the footer read.
select count() from file(currentDatabase() || '_stop_05025.parquet', Parquet, 'k UInt64, s String') where k = 24691
    settings input_format_parquet_footer_read_size = 0, log_comment = '05025_stop_outside_read',
             use_parquet_metadata_cache = 0, storage_file_read_method = 'pread', max_threads = 1, input_format_parquet_filter_push_down = 1,
             input_format_parquet_bloom_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
             input_format_parquet_dictionary_filter_push_down = 0, input_format_parquet_local_file_min_bytes_for_seek = 1048576,
             use_query_condition_cache = 0, use_columns_cache = 0;
-- The whole file in one read: the last 2 MiB before the footer are kept, and they hold k's bloom filter.
select count() from file(currentDatabase() || '_stop_05025.parquet', Parquet, 'k UInt64, s String') where k = 24691
    settings input_format_parquet_footer_read_size = 1073741824, log_comment = '05025_stop_whole_file_window',
             use_parquet_metadata_cache = 0, storage_file_read_method = 'pread', max_threads = 1, input_format_parquet_filter_push_down = 1,
             input_format_parquet_bloom_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
             input_format_parquet_dictionary_filter_push_down = 0, input_format_parquet_local_file_min_bytes_for_seek = 8192,
             use_query_condition_cache = 0, use_columns_cache = 0;
system flush logs query_log;
-- Bytes read: the footer read and k's bloom filter, or the whole file once.
select log_comment, ProfileEvents['ParquetPrefetcherReadRandomRead'],
       ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] = if(log_comment = '05025_stop_outside_read',
           65536 + (select row_groups[1].columns[1].bloom_filter_bytes from file(currentDatabase() || '_stop_05025.parquet', ParquetMetadata)),
           (select _size from file(currentDatabase() || '_stop_05025.parquet', ParquetMetadata)))
from system.query_log
where event_date >= yesterday() and current_database = currentDatabase() and type = 'QueryFinish'
      and log_comment like '05025_stop_%'
order by log_comment;

-- Compatibility contract: the setting is new in 26.10 and its SettingsChangesHistory row records the
-- pre-26.9 behavior as the fixed 64 KiB footer read. SET compatibility to an older version must
-- restore that fixed 65536, not leak the new adaptive default (0) through.
set compatibility = '26.9';
select getSetting('input_format_parquet_footer_read_size');
