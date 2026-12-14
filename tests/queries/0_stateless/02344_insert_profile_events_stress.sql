-- Tags: no-parallel, long, no-debug, no-tsan, no-msan, no-asan
SET max_rows_to_read = 0;

create table data_02344 (key Int) engine=Null;
-- 30000 small blocks are enough to fill the socket buffer with per-block ProfileEvents and cause INSERT hung.
insert into function remote('127.1', currentDatabase(), data_02344) select number from numbers(3e7) settings prefer_localhost_replica=0, max_block_size=1000, min_insert_block_size_rows=1000, min_insert_block_size_bytes=0;
