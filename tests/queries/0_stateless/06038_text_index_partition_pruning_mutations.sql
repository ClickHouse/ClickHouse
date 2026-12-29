-- Tags: no-replicated-database, no-shared-merge-tree
-- A mutation must act on the rows SELECT returns: scoping it to parts and partitions must not evaluate text-search functions without the text index transforms.

DROP TABLE IF EXISTS tab_mut_delete;
DROP TABLE IF EXISTS tab_mut_update;
DROP TABLE IF EXISTS tab_mut_repl_delete;
DROP TABLE IF EXISTS tab_mut_repl_update;

CREATE TABLE tab_mut_delete (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY s ORDER BY id;
INSERT INTO tab_mut_delete VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
ALTER TABLE tab_mut_delete DELETE WHERE id > 0 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS mutations_sync = 2;
SELECT 'alter_delete', groupArray(id) FROM (SELECT id FROM tab_mut_delete ORDER BY id);

CREATE TABLE tab_mut_update (id UInt64, s String, v UInt8 DEFAULT 0, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY s ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO tab_mut_update (id, s) VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo'), (4, 'Hello world');
UPDATE tab_mut_update SET v = 1 WHERE id = 2 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS enable_lightweight_update = 1;
SELECT 'lightweight_update', groupArray((id, v)) FROM (SELECT id, v FROM tab_mut_update ORDER BY id);
ALTER TABLE tab_mut_update UPDATE v = 2 WHERE id = 4 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS mutations_sync = 2;
SELECT 'alter_update', groupArray((id, v)) FROM (SELECT id, v FROM tab_mut_update ORDER BY id);

CREATE TABLE tab_mut_repl_delete (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06038/tab_mut_repl_delete', 'r1') PARTITION BY s ORDER BY id;
INSERT INTO tab_mut_repl_delete VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
ALTER TABLE tab_mut_repl_delete DELETE WHERE id > 0 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS mutations_sync = 2;
SELECT 'replicated_alter_delete', groupArray(id) FROM (SELECT id FROM tab_mut_repl_delete ORDER BY id);

CREATE TABLE tab_mut_repl_update (id UInt64, s String, v UInt8 DEFAULT 0, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06038/tab_mut_repl_update', 'r1') PARTITION BY s ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO tab_mut_repl_update (id, s) VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo'), (4, 'Hello world');
UPDATE tab_mut_repl_update SET v = 1 WHERE id = 2 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS enable_lightweight_update = 1;
SELECT 'replicated_lightweight_update', groupArray((id, v)) FROM (SELECT id, v FROM tab_mut_repl_update ORDER BY id);
ALTER TABLE tab_mut_repl_update UPDATE v = 2 WHERE id = 4 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS mutations_sync = 2;
SELECT 'replicated_alter_update', groupArray((id, v)) FROM (SELECT id, v FROM tab_mut_repl_update ORDER BY id);

DROP TABLE tab_mut_delete;
DROP TABLE tab_mut_update;
DROP TABLE tab_mut_repl_delete;
DROP TABLE tab_mut_repl_update;
