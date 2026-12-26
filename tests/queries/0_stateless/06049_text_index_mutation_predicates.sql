-- Mutations evaluate hasToken, hasAnyTokens, hasAllTokens and hasPhrase with the tokenizer, preprocessor and postprocessor
-- of the column's text index, as a SELECT with the same condition does.

DROP TABLE IF EXISTS tab_post;
DROP TABLE IF EXISTS tab_pre;
DROP TABLE IF EXISTS tab_tok;
DROP TABLE IF EXISTS tab_fly;
DROP TABLE IF EXISTS tab_mat;
DROP TABLE IF EXISTS tab_bad;

CREATE TABLE tab_post (id UInt64, s String, v UInt8 DEFAULT 0, w UInt8 DEFAULT 0, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_post (id, s) VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'select', groupArray(id) FROM (SELECT id FROM tab_post WHERE hasAnyTokens(s, 'hello') ORDER BY id);
ALTER TABLE tab_post UPDATE v = 1 WHERE hasAnyTokens(s, 'hello') SETTINGS mutations_sync = 2, alter_update_mode = 'heavy';
ALTER TABLE tab_post UPDATE w = hasToken(s, 'hello') WHERE 1 SETTINGS mutations_sync = 2, alter_update_mode = 'heavy';
SELECT 'alter_update', groupArray((id, v, w)) FROM (SELECT id, v, w FROM tab_post ORDER BY id);
ALTER TABLE tab_post DELETE WHERE hasAnyTokens(s, 'hello') SETTINGS mutations_sync = 2;
SELECT 'alter_delete', groupArray(id) FROM (SELECT id FROM tab_post ORDER BY id);
INSERT INTO tab_post (id, s) VALUES (4, 'Hello world'), (5, 'bar');
DELETE FROM tab_post WHERE hasPhrase(s, 'hello world') SETTINGS lightweight_delete_mode = 'alter_update';
SELECT 'lightweight_delete', groupArray(id) FROM (SELECT id FROM tab_post ORDER BY id);

CREATE TABLE tab_pre (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_pre VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'pre_select', groupArray(id) FROM (SELECT id FROM tab_pre WHERE hasToken(s, 'HELLO') ORDER BY id);
ALTER TABLE tab_pre DELETE WHERE hasToken(s, 'HELLO') SETTINGS mutations_sync = 2;
SELECT 'pre_delete', groupArray(id) FROM (SELECT id FROM tab_pre ORDER BY id);
INSERT INTO tab_pre VALUES (4, 'Hello'), (5, 'Hello World');
SELECT 'pre_all_select', groupArray(id) FROM (SELECT id FROM tab_pre WHERE hasAllTokens(s, 'HELLO WORLD') ORDER BY id);
ALTER TABLE tab_pre DELETE WHERE hasAllTokens(s, 'HELLO WORLD') SETTINGS mutations_sync = 2;
SELECT 'pre_all_delete', groupArray(id) FROM (SELECT id FROM tab_pre ORDER BY id);

CREATE TABLE tab_tok (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = splitByString)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_tok VALUES (1, 'xyz'), (2, 'foo,bar'), (3, 'foo bar');
SELECT 'tok_select', groupArray(id) FROM (SELECT id FROM tab_tok WHERE hasAnyTokens(s, 'foo') ORDER BY id);
ALTER TABLE tab_tok DELETE WHERE hasAnyTokens(s, 'foo') SETTINGS mutations_sync = 2;
SELECT 'tok_delete', groupArray(id) FROM (SELECT id FROM tab_tok ORDER BY id);

CREATE TABLE tab_fly (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_fly VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SYSTEM STOP MERGES tab_fly;
ALTER TABLE tab_fly DELETE WHERE hasAnyTokens(s, 'hello') SETTINGS mutations_sync = 0;
SELECT 'on_fly', groupArray(id) FROM (SELECT id FROM tab_fly ORDER BY id) SETTINGS apply_mutations_on_fly = 1;

-- A MATERIALIZED column is recomputed as INSERT computes it.
CREATE TABLE tab_mat (id UInt64, s String, m UInt8 MATERIALIZED hasToken(s, 'hello'), INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_mat (id, s) VALUES (1, 'xyz'), (2, 'Hello world');
ALTER TABLE tab_mat UPDATE s = concat(s, '') WHERE 1 SETTINGS mutations_sync = 2, alter_update_mode = 'heavy';
SELECT 'materialized', groupArray((id, m)) FROM (SELECT id, m FROM tab_mat ORDER BY id);

-- A condition the rewrite rejects fails at ALTER, as the SELECT does, and queues no mutation.
CREATE TABLE tab_bad (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = concat(s, '-x'))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_bad VALUES (1, 'xyz'), (2, 'hello world');
SELECT id FROM tab_bad WHERE hasToken(s, 'hello'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE tab_bad DELETE WHERE hasToken(s, 'hello') SETTINGS mutations_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT 'validation', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'tab_bad';

DROP TABLE tab_post;
DROP TABLE tab_pre;
DROP TABLE tab_tok;
DROP TABLE tab_fly;
DROP TABLE tab_mat;
DROP TABLE tab_bad;
