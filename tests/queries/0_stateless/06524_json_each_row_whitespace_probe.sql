-- The 128 MiB whitespace prefix exceeds the reader's memory limit. Generate it in small blocks.
INSERT INTO FUNCTION file(currentDatabase() || '_06524.jsonl.zst', RawBLOB)
SELECT if(number = 2048, '{"x":1}\n', repeat(' ', 65536))
FROM numbers(2049)
SETTINGS max_threads = 1, max_block_size = 32, engine_file_truncate_on_insert = 1;

SELECT sum(x) FROM file(currentDatabase() || '_06524.jsonl.zst', JSONEachRow, 'x UInt8')
SETTINGS max_threads = 1, max_parsing_threads = 2, input_format_parallel_parsing = 1,
         min_chunk_bytes_for_parallel_parsing = 1048576, max_memory_usage = 67108864;
