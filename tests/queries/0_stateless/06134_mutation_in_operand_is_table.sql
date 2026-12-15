-- A mutation reads the right side of `IN` as a table, never as a column of the mutated table, even with
-- parentheses. `ALTER ... ON CLUSTER` and `UPDATE ... ON CLUSTER` rely on this when the initiator does not
-- have the table: they take the name for a table and don't require `SELECT` on a column with this name.

DROP TABLE IF EXISTS records;
CREATE TABLE records (id UInt64, public String, hidden String) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO records VALUES (1, 'public_1', 'secret_1'), (2, 'public_2', 'secret_2');

ALTER TABLE records UPDATE public = toString('secret_1' IN (hidden)) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE records DELETE WHERE 'secret_1' IN (hidden) SETTINGS mutations_sync = 2; -- { serverError UNKNOWN_IDENTIFIER }
UPDATE records SET public = toString('secret_1' IN (hidden)) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError UNKNOWN_IDENTIFIER }
DELETE FROM records WHERE 'secret_1' IN (hidden); -- { serverError UNKNOWN_IDENTIFIER }

SELECT id, public FROM records ORDER BY id;

DROP TABLE records;
