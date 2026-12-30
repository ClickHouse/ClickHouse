-- A column that an unfinished mutation reads cannot be dropped, whatever `enable_case_insensitive_syntax` is in the session of the `DROP COLUMN`.

SET allow_nondeterministic_mutations = 1, mutations_sync = 0, alter_sync = 0;

CREATE TABLE t (k UInt32, Mixed UInt32, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t VALUES (1, 7, 'a');
SYSTEM STOP MERGES t;
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(t.Mixed) FROM t) > 0;

SET enable_case_insensitive_syntax = 0;
ALTER TABLE t DROP COLUMN Mixed; -- { serverError BAD_ARGUMENTS }
SET enable_case_insensitive_syntax = 1;
ALTER TABLE t DROP COLUMN Mixed; -- { serverError BAD_ARGUMENTS }

SYSTEM START MERGES t;
ALTER TABLE t UPDATE s = concat(s, 'c') WHERE 1 SETTINGS mutations_sync = 2;
SELECT k, Mixed, s FROM t;
SELECT count(), sum(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 't';
DROP TABLE t;
