-- Tags: no-ordinary-database, no-fasttest, use-rocksdb
-- Tag no-ordinary-database: an EmbeddedRocksDB table sometimes cannot lock its directory in an Ordinary database
-- Tag no-fasttest: in fasttest ENABLE_LIBRARIES=0, so the rocksdb engine is not enabled
-- Tag use-rocksdb: the test is skipped with a Replicated database, which does not support EmbeddedRocksDB

-- Bulk insertion cuts one INSERT into several SST files. The engine setting `bulk_insert_block_size` is
-- documented as the "Minimum size of SST files (in term of rows) created by bulk insertion"
-- (docs/reference/engines/table-engines/integrations/embedded-rocksdb.mdx), so it decides only how the
-- insert is cut into files and never which rows are visible afterwards. An insert is documented as an
-- upsert on the same page: "if the key already exists, the value will be updated, otherwise a new key
-- is created".
--
-- `bulk_insert_block_size = 3` with `min_insert_block_size_rows = 0` puts the flush threshold of the sink
-- at three rows, and `max_block_size` then fixes the chunk sizes that arrive at it. The two inserts below
-- walk the sink over all of its flush decisions: a full chunk with an empty buffer, a full chunk on top of
-- a buffered one, a small chunk behind an already full buffer, and small chunks that only together reach
-- the threshold. Whichever path is taken, every inserted row must come back exactly once.

DROP TABLE IF EXISTS rocksdb_squash_flush;
DROP TABLE IF EXISTS rocksdb_squash_accumulate;

CREATE TABLE rocksdb_squash_flush (key UInt64, value UInt64)
ENGINE = EmbeddedRocksDB PRIMARY KEY key
SETTINGS optimize_for_bulk_insert = 1, bulk_insert_block_size = 3;

CREATE TABLE rocksdb_squash_accumulate (key UInt64, value UInt64)
ENGINE = EmbeddedRocksDB PRIMARY KEY key
SETTINGS optimize_for_bulk_insert = 1, bulk_insert_block_size = 3;

-- Seven rows in chunks of 3, 3 and 1: the first chunk is already large enough and nothing is buffered,
-- the second is large enough while the first one is still buffered, and the last one is too small on its
-- own but the buffer behind it has reached the threshold.
INSERT INTO rocksdb_squash_flush SELECT number, number + 1 FROM numbers(7)
SETTINGS max_block_size = 3, max_threads = 1, max_insert_threads = 1,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, optimize_trivial_insert_select = 1;

SELECT count(), sum(key), sum(value) FROM rocksdb_squash_flush;
SELECT key, value FROM rocksdb_squash_flush ORDER BY key;

-- Four rows in chunks of one row: the first two stay buffered, the third makes the buffer reach the
-- threshold, and the fourth is left over for the end of the stream.
INSERT INTO rocksdb_squash_accumulate SELECT number, number + 1 FROM numbers(4)
SETTINGS max_block_size = 1, max_threads = 1, max_insert_threads = 1,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, optimize_trivial_insert_select = 1;

SELECT count(), sum(key), sum(value) FROM rocksdb_squash_accumulate;
SELECT key, value FROM rocksdb_squash_accumulate ORDER BY key;

-- The same keys once more, with other values: every key, flushed or still buffered when the first insert
-- ended, is a key of the table, so the documented upsert replaces all seven values.
INSERT INTO rocksdb_squash_flush SELECT number, number + 100 FROM numbers(7)
SETTINGS max_block_size = 3, max_threads = 1, max_insert_threads = 1,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, optimize_trivial_insert_select = 1;

SELECT count(), countIf(value = key + 100) FROM rocksdb_squash_flush;

DROP TABLE rocksdb_squash_flush;
DROP TABLE rocksdb_squash_accumulate;
