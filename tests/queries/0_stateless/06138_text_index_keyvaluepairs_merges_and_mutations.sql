-- Tests a text index with the `keyValuePairs` tokenizer in the cases that the tests 02346_text_index_keyvaluepairs_* do not have:
-- compact parts, parts written before `ADD INDEX`, `MATERIALIZE INDEX`, a merge, `ALTER UPDATE`, `ALTER DELETE` and a lightweight `DELETE`.
-- The map has `LowCardinality` only on the key side.
-- Each check compares a read that must use the index with a read that uses no skip index.

DROP VIEW IF EXISTS tab_check;
DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, m Map(LowCardinality(String), String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '100G';

SYSTEM STOP MERGES tab;

INSERT INTO tab SELECT number, map('level', ['error', 'warn', 'info', 'debug'][number % 4 + 1], 'service', concat('svc', toString(number % 10))) FROM numbers(0, 1000);
INSERT INTO tab SELECT number, map('level', ['error', 'warn', 'info', 'debug'][number % 4 + 1], 'service', concat('svc', toString(number % 10))) FROM numbers(1000, 1000);

ALTER TABLE tab ADD INDEX idx m TYPE text(tokenizer = 'keyValuePairs');

INSERT INTO tab SELECT number, map('level', ['error', 'warn', 'info', 'debug'][number % 4 + 1], 'service', concat('svc', toString(number % 10))) FROM numbers(2000, 1000);
INSERT INTO tab SELECT number, map('level', ['error', 'warn', 'info', 'debug'][number % 4 + 1], 'service', concat('svc', toString(number % 10))) FROM numbers(3000, 1000);

CREATE VIEW tab_check AS SELECT
    (SELECT (count(), sum(id)) FROM tab WHERE m['level'] = 'error' SETTINGS force_data_skipping_indices = 'idx')
        = (SELECT (count(), sum(id)) FROM tab WHERE m['level'] = 'error' SETTINGS use_skip_indexes = 0) AS equals_matches,
    (SELECT (count(), sum(id)) FROM tab WHERE m['level'] IN ('warn', 'debug') SETTINGS force_data_skipping_indices = 'idx')
        = (SELECT (count(), sum(id)) FROM tab WHERE m['level'] IN ('warn', 'debug') SETTINGS use_skip_indexes = 0) AS in_matches,
    (SELECT (count(), sum(id)) FROM tab WHERE mapContainsKeyValue(m, 'service', 'svc7') SETTINGS force_data_skipping_indices = 'idx')
        = (SELECT (count(), sum(id)) FROM tab WHERE mapContainsKeyValue(m, 'service', 'svc7') SETTINGS use_skip_indexes = 0) AS map_contains_matches,
    (SELECT count() FROM tab WHERE m['level'] = 'error' SETTINGS force_data_skipping_indices = 'idx') AS rows_with_error;

SELECT 'parts', count(), groupUniqArray(part_type) FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;
SELECT 'two parts without the index and two with it', * FROM tab_check;

SYSTEM START MERGES tab;

ALTER TABLE tab MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;
SELECT 'after MATERIALIZE INDEX', * FROM tab_check;

OPTIMIZE TABLE tab FINAL;
SELECT 'parts', count(), groupUniqArray(part_type) FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;
SELECT 'after the merge', * FROM tab_check;

ALTER TABLE tab UPDATE m = map('level', 'error', 'service', m['service']) WHERE id % 5 = 0 SETTINGS mutations_sync = 2;
SELECT 'after ALTER UPDATE', * FROM tab_check;

ALTER TABLE tab DELETE WHERE m['service'] = 'svc5' SETTINGS mutations_sync = 2;
SELECT 'after ALTER DELETE', * FROM tab_check;

DELETE FROM tab WHERE id % 7 = 0;
SELECT 'after lightweight DELETE', * FROM tab_check;

-- The settings of a subquery are applied, so the checks above do force the index.
SELECT (SELECT count() FROM tab WHERE m['level'] = 'error' SETTINGS force_data_skipping_indices = 'no_such_index'); -- { serverError INDEX_NOT_USED }

DROP VIEW tab_check;
DROP TABLE tab;
