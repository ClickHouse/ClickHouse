-- Tags: atomic-database

DROP TABLE IF EXISTS test;
CREATE TABLE test (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
INSERT INTO test SELECT number, 'str_' || toString(number) FROM numbers(10);
DROP DICTIONARY IF EXISTS test_dict;
CREATE DICTIONARY test_dict
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE test))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000);
DROP TABLE IF EXISTS view_source;
CREATE TABLE view_source (id UInt64) ENGINE=MergeTree ORDER BY id;
INSERT INTO view_source SELECT * FROM numbers(5);
DROP VIEW IF EXISTS view;
CREATE VIEW view AS SELECT id, dictGet('test_dict', 'value', id) as value FROM view_source;

CREATE OR REPLACE DICTIONARY test_dict
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE view))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000); -- {serverError INFINITE_LOOP}

REPLACE DICTIONARY test_dict
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE view))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000); -- {serverError INFINITE_LOOP}


DROP DICTIONARY IF EXISTS test_dict_2;
CREATE DICTIONARY test_dict_2
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE view))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000);

EXCHANGE DICTIONARIES test_dict AND test_dict_2; -- {serverError INFINITE_LOOP}

DROP DICTIONARY test_dict_2;

CREATE OR REPLACE DICTIONARY test_dict_2
(
    id UInt64,
    value String
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE view))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 1000); 

EXCHANGE DICTIONARIES test_dict AND test_dict_2; -- {serverError INFINITE_LOOP}

DROP DICTIONARY test_dict;
RENAME DICTIONARY test_dict_2 to test_dict; -- {serverError INFINITE_LOOP}

DROP DICTIONARY test_dict_2;
DROP VIEW view;
DROP TABLE test;
DROP TABLE view_source;

-- An ALTER after EXCHANGE DICTIONARIES must keep the dependencies on the exchanged name.
CREATE TABLE exchange_source (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE DICTIONARY exchanged_a (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'exchange_source')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY exchanged_b (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'exchange_source')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY reads_a (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'exchanged_a')) LAYOUT(FLAT()) LIFETIME(0);
ALTER TABLE exchanged_a MODIFY COMMENT 'before the exchange';
EXCHANGE DICTIONARIES exchanged_a AND exchanged_b;
ALTER TABLE exchanged_a MODIFY COMMENT 'after the exchange';
SELECT loading_dependent_table FROM system.tables WHERE database = currentDatabase() AND name = 'exchanged_a';
CREATE OR REPLACE DICTIONARY exchanged_a (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'reads_a')) LAYOUT(FLAT()) LIFETIME(0); -- { serverError INFINITE_LOOP }
DROP DICTIONARY exchanged_a; -- { serverError HAVE_DEPENDENT_OBJECTS }
SET check_referential_table_dependencies = 1;
DROP DICTIONARY exchanged_a; -- { serverError HAVE_DEPENDENT_OBJECTS }
SET check_referential_table_dependencies = 0;
DROP DICTIONARY reads_a;
DROP DICTIONARY exchanged_a;
DROP DICTIONARY exchanged_b;

-- CREATE OR REPLACE of an altered dictionary that another dictionary reads drops the replaced one.
CREATE DICTIONARY replaced_c (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'exchange_source')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY reads_c (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'replaced_c')) LAYOUT(FLAT()) LIFETIME(0);
ALTER TABLE replaced_c MODIFY COMMENT 'altered';
CREATE OR REPLACE DICTIONARY replaced_c (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'exchange_source')) LAYOUT(FLAT()) LIFETIME(0) COMMENT 'replaced';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_tmp_replace');
SELECT comment, loading_dependencies_table, loading_dependent_table FROM system.tables WHERE database = currentDatabase() AND name = 'replaced_c';
DROP DICTIONARY reads_c;
DROP DICTIONARY replaced_c;
DROP TABLE exchange_source;
