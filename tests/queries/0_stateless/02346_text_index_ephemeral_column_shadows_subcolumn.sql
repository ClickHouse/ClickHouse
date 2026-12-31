-- Tags: no-parallel-replicas
-- no-parallel-replicas: the EXPLAIN check reads the plan of the initiator query.

-- An `EPHEMERAL` column has the name of a stored subcolumn with a text index, or of a prefix of it. A query reads the subcolumn, also where the index cannot answer it.

SET query_plan_direct_read_from_text_index = 1, use_skip_indexes_if_final = 1;

DROP TABLE IF EXISTS t_keys;
DROP TABLE IF EXISTS t_phrase;
DROP TABLE IF EXISTS t_prefix;

CREATE TABLE t_keys (k UInt64, x String, y UInt64, s String, m Map(String, String)) ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES t_keys;

INSERT INTO t_keys VALUES (1, 'seven', 0, 'five', {'five':'1'});
ALTER TABLE t_keys ADD INDEX idx_keys (m.keys) TYPE text(tokenizer = 'array'), ADD INDEX idx_s (s) TYPE text(tokenizer = 'splitByNonAlpha');
INSERT INTO t_keys VALUES (2, 'seven', 0, 'five', {'five':'1'});
ALTER TABLE t_keys ADD COLUMN `m.keys` Array(String) EPHEMERAL [x];

SELECT 'part without the index';
SELECT k FROM t_keys WHERE has(m.keys, 'five') ORDER BY k;
SELECT k FROM t_keys WHERE has(m.keys, 'seven') ORDER BY k;

SELECT 'FINAL';
SELECT k FROM t_keys FINAL WHERE has(m.keys, 'five') ORDER BY k;
SELECT k FROM t_keys FINAL WHERE has(m.keys, 'seven') ORDER BY k;

SELECT 'patch part';
UPDATE t_keys SET y = 1 WHERE k = 2 SETTINGS enable_lightweight_update = 1;
SELECT k FROM t_keys WHERE has(m.keys, 'five') ORDER BY k;

SELECT 'the other index is still read directly';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k FROM t_keys WHERE has(m.keys, 'five') AND hasToken(s, 'five')) WHERE explain ILIKE '%__text_index_idx_s%';

SELECT 'index in every part, phrase evaluated on the column';
CREATE TABLE t_phrase (k UInt64, x String, t Tuple(s String), INDEX idx (t.s) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_phrase VALUES (1, 'six seven', tuple('four five'));
ALTER TABLE t_phrase ADD COLUMN `t.s` String EPHEMERAL x;
SELECT k FROM t_phrase WHERE hasPhrase(t.s, 'four five');
SELECT k FROM t_phrase WHERE hasPhrase(t.s, 'six seven');

SELECT 'the EPHEMERAL column has the name of a prefix';
CREATE TABLE t_prefix (k UInt64, x String, d JSON, INDEX idx (d.a.b::String) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_prefix VALUES (1, 'five four', '{"a":{"b":"four five"}}');
ALTER TABLE t_prefix ADD COLUMN `d.a` Tuple(b String) EPHEMERAL tuple(x);
SELECT 'four five', k FROM t_prefix WHERE hasPhrase(d.a.b::String, 'four five');
SELECT 'five four', k FROM t_prefix WHERE hasPhrase(d.a.b::String, 'five four');

DROP TABLE t_keys;
DROP TABLE t_phrase;
DROP TABLE t_prefix;
