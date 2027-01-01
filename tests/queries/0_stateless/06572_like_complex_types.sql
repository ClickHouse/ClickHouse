-- `LIKE` over an array, a tuple, a map or `JSON` is true if any of the elements matches.
-- https://github.com/ClickHouse/ClickHouse/issues/148823

SELECT 'issue';
SELECT [12345, 67890] LIKE '%234%', [12345, 67890] LIKE '%5,6%', [12345, 67890] LIKE '[1%';
DROP TABLE IF EXISTS site_datasets;
CREATE TABLE site_datasets (name String, tags Array(String)) ENGINE = MergeTree ORDER BY name;
INSERT INTO site_datasets VALUES ('a', ['weather', 'Forecasting']), ('b', ['fore', 'cast']), ('c', []);
SELECT name FROM site_datasets WHERE tags ILIKE '%forecast%' ORDER BY name;
SELECT name FROM site_datasets WHERE tags NOT ILIKE '%forecast%' ORDER BY name;
SELECT name FROM site_datasets WHERE NOT (tags ILIKE '%forecast%') ORDER BY name;
DROP TABLE site_datasets;

SELECT 'types: an element matches, the text around the elements does not';
SELECT [[1], [23, 4]] AS x, x LIKE '23', x LIKE '%,%';
SELECT CAST((1, 'abc'), 'Tuple(num UInt8, str String)') AS x, x LIKE 'abc', x LIKE 'str';
SELECT map('key', 42) AS x, x LIKE 'key', x LIKE '42', x LIKE '%:%';
SELECT '{"a":{"b":"text"},"c":[1,{"d":"deep"}]}'::JSON AS x, x LIKE 'text', x LIKE 'deep', x LIKE '%a%', x LIKE '%{%';
SELECT '{"a":{"b":"text"},"c":[1,{"d":"deep"}]}'::JSON(max_dynamic_paths = 0) AS x, x LIKE 'text', x LIKE 'deep', x LIKE '%a%', x LIKE '%{%';
SELECT '{"a":{"b":"text"},"c":[1,{"d":"deep"}]}'::JSON(`a.b` String, c Array(Dynamic)) AS x, x LIKE 'text', x LIKE 'deep', x LIKE '%a%', x LIKE '%{%';
SELECT CAST([1, 23], 'Variant(Array(UInt8), String)') AS x, x LIKE '23', x LIKE '%,%';
SELECT CAST([1, 23], 'Dynamic') AS x, x LIKE '23', x LIKE '%,%';
SELECT CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))') AS x, x LIKE 'b', x LIKE '%\'%';
SELECT CAST(['a', NULL], 'Array(LowCardinality(Nullable(String)))') AS x, x LIKE 'a', x LIKE 'NULL';
SELECT CAST(['2024-01-02'], 'Array(Date)') AS x, x LIKE '2024%', x LIKE '[%';
SELECT CAST((1, 'abc'), 'Nullable(Tuple(UInt8, String))') AS x, x LIKE 'abc', x LIKE '(%' SETTINGS allow_experimental_nullable_tuple_type = 1;

SELECT 'NOT LIKE is the negation';
SELECT countIf((x LIKE '%7%') = (x NOT LIKE '%7%')), countIf((x ILIKE '%A7%') = (x NOT ILIKE '%A7%')), countIf(x LIKE '%7%'), countIf(x ILIKE '%A7%')
FROM (SELECT [(number, number % 3 ? NULL : 'a' || toString(number)), (number * 3, 'b')] AS x FROM numbers(1000));

SELECT 'NULL and empty values';
SELECT [] LIKE '%', [] NOT LIKE '%', [NULL] LIKE '%', [NULL] NOT LIKE '%', (NULL, 'a') LIKE '%', (NULL, 'a') NOT LIKE '%';
SELECT tuple() LIKE '%', tuple() NOT LIKE '%', map() LIKE '%', map() NOT LIKE '%', '{}'::JSON LIKE '%', '{}'::JSON NOT LIKE '%';

SELECT 'ESCAPE and patterns in a column';
SELECT ['50%', '7'] LIKE '50#%' ESCAPE '#', ['500', '7'] LIKE '50#%' ESCAPE '#', [['50%']] NOT LIKE '50#%' ESCAPE '#';
SELECT number, [[number, 10], []] LIKE toString(number) || '%', [1, 2] LIKE toString(number), ['a', 'b%'] LIKE 'b#%' || if(number = 1, '', 'x') ESCAPE '#' FROM numbers(3);
SELECT '{}'::JSON LIKE '%' ESCAPE 'ab'; -- { serverError BAD_ARGUMENTS }
SELECT [] LIKE '%' ESCAPE 'ab'; -- { serverError BAD_ARGUMENTS }
SELECT tuple() NOT LIKE '%' ESCAPE 'ab'; -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON LIKE 'a#b' ESCAPE '#'; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT '{}'::JSON LIKE '%' ESCAPE '#', [] NOT LIKE '#%' ESCAPE '#';

SELECT 'JSONAllValues text index: the strings inside of an array or an object are escaped there';
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
DROP TABLE IF EXISTS t_ngrams;
DROP TABLE IF EXISTS t_words;
DROP TABLE IF EXISTS t_array;
CREATE TABLE t_ngrams (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = ngrams(3))) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_words (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_array (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = array)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_ngrams
SELECT shape.1 * 10 + value.1, replaceOne(shape.2, '?', toJSONString(value.2))
FROM
(
    SELECT
        arrayJoin([(1, '{"a": ?}'), (2, '{"a": ["-", ?]}'), (3, '{"a": [{"b": ?}]}')]) AS shape,
        arrayJoin([(1, '/api/v1'), (2, 'it\'s new'), (3, 'line\nbreak x'), (4, 'back\\slash')]) AS value
);
INSERT INTO t_words SELECT * FROM t_ngrams;
INSERT INTO t_array SELECT * FROM t_ngrams;

SELECT
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%/api/v1%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%it\'s new%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%line\nbreak x%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%back\\\\slash%')
SETTINGS use_skip_indexes = 0;
SELECT
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%/api/v1%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%it\'s new%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%line\nbreak x%'),
    (SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%back\\\\slash%')
SETTINGS use_skip_indexes = 1;
SELECT
    (SELECT arraySort(groupArray(id)) FROM t_words WHERE j.a LIKE '%/api/v1%'),
    (SELECT arraySort(groupArray(id)) FROM t_words WHERE j.a LIKE '%it\'s new%'),
    (SELECT arraySort(groupArray(id)) FROM t_words WHERE j.a LIKE '%line\nbreak x%'),
    (SELECT arraySort(groupArray(id)) FROM t_words WHERE j.a LIKE '%back\\\\slash%'),
    (SELECT arraySort(groupArray(id)) FROM t_words WHERE j.a ILIKE '%BREAK%')
SETTINGS use_skip_indexes = 1;
SELECT
    (SELECT arraySort(groupArray(id)) FROM t_array WHERE j.a LIKE '/api%'),
    (SELECT arraySort(groupArray(id)) FROM t_array WHERE j.a LIKE 'it\'s%'),
    (SELECT arraySort(groupArray(id)) FROM t_array WHERE j.a ILIKE 'LINE%')
SETTINGS use_skip_indexes = 1;

-- The index is used if a part of the pattern can be looked up.
SELECT arraySort(groupArray(id)) FROM t_ngrams WHERE j.a LIKE '%/api/v1%' SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_array WHERE j.a LIKE '/api%' SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx'; -- { serverError INDEX_NOT_USED }

DROP TABLE t_ngrams;
DROP TABLE t_words;
DROP TABLE t_array;
