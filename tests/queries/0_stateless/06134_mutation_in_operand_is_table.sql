-- Tags: use-rocksdb
-- A mutation qualifies the right side of `IN` with the database, even when it is written in parentheses, and
-- reads it as a table: `IN (hidden)` is `IN (db.hidden)`. Only when no such table exists and `db` is also the name
-- of the mutated table, or of one of its columns, is `db.hidden` read as a column. The `SELECT` check of the
-- columns that a mutation reads requires `SELECT` on a column of this name in that case only.

DROP TABLE IF EXISTS records;
CREATE TABLE records (id UInt64, public String, hidden String) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO records VALUES (1, 'public_1', 'secret_1'), (2, 'public_2', 'secret_2');

ALTER TABLE records UPDATE public = toString('secret_1' IN (hidden)) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE records DELETE WHERE 'secret_1' IN (hidden) SETTINGS mutations_sync = 2; -- { serverError UNKNOWN_IDENTIFIER }
UPDATE records SET public = toString('secret_1' IN (hidden)) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError UNKNOWN_IDENTIFIER }
DELETE FROM records WHERE 'secret_1' IN (hidden); -- { serverError UNKNOWN_IDENTIFIER }

SELECT id, public FROM records ORDER BY id;

-- The same for a table with its own `DELETE`, which does not go through `ALTER`.
DROP TABLE IF EXISTS records_kv;
CREATE TABLE records_kv (id UInt64, public String, hidden String) ENGINE = EmbeddedRocksDB PRIMARY KEY id;
INSERT INTO records_kv VALUES (1, 'public_1', 'secret_1'), (2, 'public_2', 'secret_2');
DELETE FROM records_kv WHERE 'secret_1' IN (hidden); -- { serverError UNKNOWN_IDENTIFIER }

SELECT id, public FROM records_kv ORDER BY id;

DROP TABLE records;
DROP TABLE records_kv;
