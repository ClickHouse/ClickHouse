-- The same as `05407_insert_buffer_recreated_destination_too_many_parts_gate`, in an `Ordinary` database, whose
-- tables have no UUID: a destination that is dropped and recreated under the same name is still a different table,
-- and the flush of the `Buffer` into it must get its own `Too many parts` check instead of reusing the acceptance
-- made for the old table.

SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'fatal';

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
USE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS parts_to_throw_insert = 1000;

-- A single row fits into the buffer; the next row flushes it to the destination.
CREATE TABLE buf (n UInt64)
    ENGINE = Buffer(currentDatabase(), dst, 1, 1000000, 1000000, 1000000, 1, 1000000000, 1000000000);

-- Three single-row blocks: the first two are flushed to the destination, which accepts the writes;
-- the last row stays in the buffer.
INSERT INTO buf SELECT number FROM numbers(3)
    SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1,
        max_insert_threads = 1;

SELECT count() FROM dst;
SELECT count() FROM buf;

-- The destination is replaced by a new table with the same name, which is already at its limit.
DROP TABLE dst SYNC;
CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS parts_to_throw_insert = 1;
INSERT INTO dst VALUES (100);

-- The flush of the remaining row is a write into the new table: it is checked and rejected.
OPTIMIZE TABLE buf; -- { serverError TOO_MANY_PARTS }

SELECT n FROM dst ORDER BY n;
SELECT count() FROM buf;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
