-- The cache of recently seen keys in parallel `LIMIT BY` copies the bytes of every `String` key that takes an entry,
-- and the bytes of a replaced key stay until a compaction. The three 256-byte keys fall into the same set of two
-- entries and replace one another every two rows, so a block of 65536 rows replaces 8 MiB of keys. The cache compacts
-- the bytes before they exceed twice the bytes of the held keys by 1 MiB.

SET allow_parallel_limit_by = 1, max_threads = 4;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

CREATE TABLE replaced_string_keys (k LowCardinality(String)) ENGINE = Memory;
INSERT INTO replaced_string_keys SELECT concat(repeat('x', 248), ['00001248', '00001966', '00002004'][intDiv(number, 2) % 3 + 1])
FROM numbers(262144) SETTINGS max_block_size = 65536;

SELECT count() FROM (SELECT k FROM replaced_string_keys LIMIT 1 BY k) SETTINGS max_memory_usage = '20M';

DROP TABLE replaced_string_keys;
