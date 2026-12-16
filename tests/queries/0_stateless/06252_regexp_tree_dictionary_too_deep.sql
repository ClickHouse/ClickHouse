-- A regexp_tree dictionary whose parent_id chain is deeper than the thread stack allows fails with TOO_DEEP_RECURSION instead of crashing the server.
-- `.*` has no literal part, so the load does not build a vectorscan database of thousands of patterns.

DROP DICTIONARY IF EXISTS regexp_dict_deep;
DROP DICTIONARY IF EXISTS regexp_dict_chain;
DROP DICTIONARY IF EXISTS regexp_dict_short;
DROP TABLE IF EXISTS regexp_deep;
DROP TABLE IF EXISTS regexp_chain;
DROP TABLE IF EXISTS regexp_short;

CREATE TABLE regexp_deep (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_deep SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(100000);

CREATE DICTIONARY regexp_dict_deep (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_deep' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

-- The walk over the tree while loading.
SYSTEM RELOAD DICTIONARY regexp_dict_deep; -- { serverError TOO_DEEP_RECURSION }

-- A shorter chain loads on the builds with the smallest frames; then the walk towards the root in dictGet is too deep.
CREATE TABLE regexp_chain (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_chain SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(20000);

CREATE DICTIONARY regexp_dict_chain (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_chain' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

SELECT dictGet('regexp_dict_chain', 'k', 'a'); -- { serverError TOO_DEEP_RECURSION }

CREATE TABLE regexp_short (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_short SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(3);

CREATE DICTIONARY regexp_dict_short (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_short' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

SELECT dictGet('regexp_dict_short', 'k', 'a'), dictGetOrDefault('regexp_dict_short', 'k', materialize('a'), toString(number)) FROM numbers(1);

DROP DICTIONARY regexp_dict_deep;
DROP DICTIONARY regexp_dict_chain;
DROP DICTIONARY regexp_dict_short;
DROP TABLE regexp_deep;
DROP TABLE regexp_chain;
DROP TABLE regexp_short;
