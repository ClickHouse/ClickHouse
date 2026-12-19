-- A row in the source of a `regexp_tree` dictionary must have as many `values` as `keys`.

DROP DICTIONARY IF EXISTS regexp_dict;
DROP TABLE IF EXISTS regexp_dict_source;

CREATE TABLE regexp_dict_source
(
    id UInt64,
    parent_id UInt64,
    regexp String,
    keys Array(String),
    values Array(String)
) ENGINE = Memory;

SELECT 'No values';

INSERT INTO regexp_dict_source VALUES (1, 0, '.*', ['name'], []);

CREATE DICTIONARY regexp_dict
(
    regexp String,
    name String DEFAULT 'missing',
    version String DEFAULT 'unknown'
)
PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_source'))
LIFETIME(0)
LAYOUT(REGEXP_TREE);

SELECT dictGet('regexp_dict', 'name', 'anything'); -- { serverError INCORRECT_DICTIONARY_DEFINITION }
SELECT extract(last_exception, 'The sizes of .* with id \\d+') FROM system.dictionaries WHERE database = currentDatabase() AND name = 'regexp_dict';

SELECT 'Fewer values than keys';

TRUNCATE TABLE regexp_dict_source;
INSERT INTO regexp_dict_source VALUES (1, 0, 'Linux', ['name'], ['Linux']), (2, 1, 'tlinux', ['name', 'version'], ['TencentOS']);

SYSTEM RELOAD DICTIONARY regexp_dict; -- { serverError INCORRECT_DICTIONARY_DEFINITION }
SELECT extract(last_exception, 'The sizes of .* with id \\d+') FROM system.dictionaries WHERE database = currentDatabase() AND name = 'regexp_dict';

SELECT 'More values than keys';

TRUNCATE TABLE regexp_dict_source;
INSERT INTO regexp_dict_source VALUES (3, 0, '.*', ['name'], ['Linux', '6.1']);

SYSTEM RELOAD DICTIONARY regexp_dict; -- { serverError INCORRECT_DICTIONARY_DEFINITION }
SELECT extract(last_exception, 'The sizes of .* with id \\d+') FROM system.dictionaries WHERE database = currentDatabase() AND name = 'regexp_dict';

SELECT 'Equal sizes';

-- A node without attributes has empty `keys` and `values`.
TRUNCATE TABLE regexp_dict_source;
INSERT INTO regexp_dict_source VALUES (1, 0, 'Linux', [], []), (2, 1, 'tlinux', ['name', 'version'], ['TencentOS', '3']);

SYSTEM RELOAD DICTIONARY regexp_dict;
SELECT dictGet('regexp_dict', ('name', 'version'), arrayJoin(['Linux/tlinux', 'Linux', 'Windows']));
SELECT id, parent_id, regexp, arraySort(arrayZip(keys, values)) FROM dictionary(regexp_dict) ORDER BY id;

DROP DICTIONARY regexp_dict;
DROP TABLE regexp_dict_source;
