-- With `share_nested_offsets = 0`, `n.a` and `n.b` are ordinary columns and the name `n` is free. An `ALTER` through an
-- Alias of such a table must do the same as the `ALTER` of the table itself.

DROP TABLE IF EXISTS direct;
DROP TABLE IF EXISTS al_chain;
DROP TABLE IF EXISTS al;
DROP TABLE IF EXISTS target;
DROP TABLE IF EXISTS al_shared;
DROP TABLE IF EXISTS shared;

CREATE TABLE direct (id UInt64, `n.a` Array(String), `n.b` Array(String), `s.a` String) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE TABLE target (id UInt64, `n.a` Array(String), `n.b` Array(String), `s.a` String) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
-- `al_chain` is created before `al`, because an Alias of an existing Alias is refused.
CREATE TABLE al_chain ENGINE = Alias('al');
CREATE TABLE al ENGINE = Alias('target');

INSERT INTO direct VALUES (1, ['x', 'y'], ['z'], 'w');
INSERT INTO target VALUES (1, ['x', 'y'], ['z'], 'w');

-- There is no column `n`, so these commands do nothing.
ALTER TABLE direct MODIFY COLUMN IF EXISTS n UInt8;
ALTER TABLE al MODIFY COLUMN IF EXISTS n UInt8;
ALTER TABLE direct RENAME COLUMN IF EXISTS n TO k;
ALTER TABLE al RENAME COLUMN IF EXISTS n TO k;
ALTER TABLE direct DROP COLUMN IF EXISTS n;
ALTER TABLE al DROP COLUMN IF EXISTS n;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table IN ('direct', 'target');

ALTER TABLE direct ADD COLUMN n UInt32 DEFAULT 1;
ALTER TABLE al ADD COLUMN n UInt32 DEFAULT 1;
ALTER TABLE direct DROP COLUMN n;
ALTER TABLE al DROP COLUMN n;
ALTER TABLE direct ADD COLUMN IF NOT EXISTS n UInt32 DEFAULT 2;
ALTER TABLE al_chain ADD COLUMN IF NOT EXISTS n UInt32 DEFAULT 2;
ALTER TABLE direct RENAME COLUMN `n.a` TO m;
ALTER TABLE al RENAME COLUMN `n.a` TO m;

-- The preprocessor of a text index is checked against the columns that the same `ALTER` adds.
ALTER TABLE direct ADD COLUMN IF NOT EXISTS s String, ADD INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s));
ALTER TABLE al ADD COLUMN IF NOT EXISTS s String, ADD INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s));

SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table IN ('direct', 'target') ORDER BY table, position;
SELECT 'direct', * FROM direct;
SELECT 'target', * FROM target;

-- With `share_nested_offsets = 1`, `n.a` is a part of the `Nested` column `n`.
CREATE TABLE shared (id UInt64, `n.a` Array(String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1;
CREATE TABLE al_shared ENGINE = Alias('shared');
ALTER TABLE al_shared ADD COLUMN IF NOT EXISTS n UInt32;
ALTER TABLE al_shared RENAME COLUMN `n.a` TO m; -- { serverError BAD_ARGUMENTS }
SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table = 'shared' ORDER BY position;

DROP TABLE al_shared;
DROP TABLE shared;
DROP TABLE al_chain;
DROP TABLE al;
DROP TABLE target;
DROP TABLE direct;
