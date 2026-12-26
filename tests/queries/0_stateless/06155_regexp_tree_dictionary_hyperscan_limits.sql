-- Tags: use-vectorscan
-- The literals that `RegExpTreeDictionary` compiles with Vectorscan obey `max_hyperscan_regexp_length` and `max_hyperscan_regexp_total_length`.

DROP DICTIONARY IF EXISTS regexp_dict_limits;
DROP DICTIONARY IF EXISTS regexp_dict_complex;
DROP TABLE IF EXISTS regexp_dict_limits_source;
DROP TABLE IF EXISTS regexp_dict_complex_source;

CREATE TABLE regexp_dict_limits_source
(
    id UInt64,
    parent_id UInt64,
    regexp String,
    keys Array(String),
    values Array(String)
) ENGINE = Memory;

-- Both are literals: a 6-byte and a 3-byte one, 9 bytes in total.
INSERT INTO regexp_dict_limits_source VALUES (1, 0, 'abcdef', ['name'], ['long']), (2, 0, 'xyz', ['name'], ['short']);

SELECT 'length limit below the longest literal';
CREATE DICTIONARY regexp_dict_limits (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_limits_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(max_hyperscan_regexp_length = 5);
SYSTEM RELOAD DICTIONARY regexp_dict_limits; -- { serverError BAD_ARGUMENTS }
SELECT dictGet('regexp_dict_limits', 'name', 'xyz'); -- { serverError BAD_ARGUMENTS }
DROP DICTIONARY regexp_dict_limits;

SELECT 'length limit equal to the longest literal';
CREATE DICTIONARY regexp_dict_limits (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_limits_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(max_hyperscan_regexp_length = 6);
SELECT dictGet('regexp_dict_limits', 'name', '__abcdef__'), dictGet('regexp_dict_limits', 'name', '__xyz__');
DROP DICTIONARY regexp_dict_limits;

SELECT 'total length limit below the sum';
CREATE DICTIONARY regexp_dict_limits (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_limits_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(max_hyperscan_regexp_total_length = 8);
SYSTEM RELOAD DICTIONARY regexp_dict_limits; -- { serverError BAD_ARGUMENTS }
DROP DICTIONARY regexp_dict_limits;

SELECT 'total length limit equal to the sum';
CREATE DICTIONARY regexp_dict_limits (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_limits_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(max_hyperscan_regexp_total_length = 9);
SELECT dictGet('regexp_dict_limits', 'name', '__abcdef__'), dictGet('regexp_dict_limits', 'name', '__xyz__');
DROP DICTIONARY regexp_dict_limits;

SELECT 'limits do not apply without Vectorscan';
CREATE DICTIONARY regexp_dict_limits (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_limits_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(regexp_dict_allow_hyperscan = 0, max_hyperscan_regexp_length = 1, max_hyperscan_regexp_total_length = 1);
SELECT dictGet('regexp_dict_limits', 'name', '__abcdef__'), dictGet('regexp_dict_limits', 'name', '__xyz__');
DROP DICTIONARY regexp_dict_limits;

SELECT 'limits do not apply to regular expressions evaluated by RE2';
CREATE TABLE regexp_dict_complex_source
(
    id UInt64,
    parent_id UInt64,
    regexp String,
    keys Array(String),
    values Array(String)
) ENGINE = Memory;
INSERT INTO regexp_dict_complex_source VALUES (1, 0, '^\\d+$', ['name'], ['digits']);
CREATE DICTIONARY regexp_dict_complex (regexp String, name String)
PRIMARY KEY(regexp)
SOURCE(CLICKHOUSE(TABLE 'regexp_dict_complex_source'))
LIFETIME(0)
LAYOUT(regexp_tree)
SETTINGS(max_hyperscan_regexp_length = 1, max_hyperscan_regexp_total_length = 1);
SELECT dictGet('regexp_dict_complex', 'name', '12345');

DROP DICTIONARY regexp_dict_complex;
DROP TABLE regexp_dict_complex_source;
DROP TABLE regexp_dict_limits_source;
