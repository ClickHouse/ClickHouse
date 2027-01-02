-- Tags: no-shared-catalog
-- Keep one part without the index and one with it.
DROP TABLE IF EXISTS t_nullable_preprocessor;
CREATE TABLE t_nullable_preprocessor (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES t_nullable_preprocessor;
INSERT INTO t_nullable_preprocessor VALUES (1, 'foo bar'), (2, 'baz');
ALTER TABLE t_nullable_preprocessor ADD INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = nullIf(s, 'baz'));
INSERT INTO t_nullable_preprocessor VALUES (3, 'foo'), (4, 'baz');

SELECT count() FROM t_nullable_preprocessor WHERE hasToken(s, 'foo') SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT count() FROM t_nullable_preprocessor WHERE hasToken(s, 'foo') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id, hasToken(s, 'foo') FROM t_nullable_preprocessor ORDER BY id;
SELECT id FROM t_nullable_preprocessor WHERE NOT hasToken(s, 'foo') ORDER BY id SETTINGS use_skip_indexes = 0;

DROP TABLE t_nullable_preprocessor;
