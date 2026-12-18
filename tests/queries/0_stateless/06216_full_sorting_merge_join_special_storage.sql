-- Tags: no-parallel-replicas
-- no-parallel-replicas: Can't execute JOIN with any of the algorithms enabled by the 'join_algorithm' setting (NOT_IMPLEMENTED)

-- `join_algorithm` is a list of candidates, not a command: "Several algorithms can be specified,
-- and an available one would be chosen for a particular query based on kind/strictness and table
-- engine" (the `join_algorithm` declaration in src/Core/Settings.cpp, rendered at
-- /reference/settings/session-settings/join#join_algorithm). Only `direct` looks up a key-value
-- right table such as a Dictionary by key. Without `direct` in the list the Dictionary is read as
-- an ordinary table, so `full_sorting_merge` joins it. With `direct` in the list the Dictionary
-- stays a key-value storage: `full_sorting_merge` is not available for it and is skipped.

DROP DICTIONARY IF EXISTS fsmj_dict;
DROP TABLE IF EXISTS fsmj_dict_source;
DROP TABLE IF EXISTS fsmj_left;

CREATE TABLE fsmj_left (key UInt64, v String) ENGINE = Memory;
INSERT INTO fsmj_left VALUES (1, 'a'), (3, 'b');

CREATE TABLE fsmj_dict_source (key UInt64, w String) ENGINE = Memory;
INSERT INTO fsmj_dict_source VALUES (1, 'x'), (2, 'y');

CREATE DICTIONARY fsmj_dict (key UInt64, w String)
PRIMARY KEY key
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'fsmj_dict_source'))
LIFETIME(MIN 0 MAX 0)
LAYOUT(FLAT());

SELECT 'full_sorting_merge alone reads a Dictionary as an ordinary table';
SELECT l.v, d.w FROM fsmj_left AS l INNER JOIN fsmj_dict AS d ON l.key = d.key
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge';

SELECT 'direct cannot execute a RIGHT JOIN, and full_sorting_merge cannot read a key-value storage';
SELECT l.v, d.w FROM fsmj_left AS l RIGHT JOIN fsmj_dict AS d ON l.key = d.key
SETTINGS join_algorithm = 'direct,full_sorting_merge'; -- { serverError NOT_IMPLEMENTED }

SELECT 'the same result with hash listed after full_sorting_merge';
SELECT l.v, d.w FROM fsmj_left AS l INNER JOIN fsmj_dict AS d ON l.key = d.key
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge,hash';

SELECT 'a LEFT JOIN keeps every left row';
SELECT count() FROM fsmj_left AS l LEFT JOIN fsmj_dict AS d ON l.key = d.key
SETTINGS join_algorithm = 'full_sorting_merge,hash';

SELECT 'the same result without full_sorting_merge in the list';
SELECT l.v, d.w FROM fsmj_left AS l INNER JOIN fsmj_dict AS d ON l.key = d.key
ORDER BY ALL
SETTINGS join_algorithm = 'hash';

DROP DICTIONARY fsmj_dict;
DROP TABLE fsmj_dict_source;
DROP TABLE fsmj_left;
