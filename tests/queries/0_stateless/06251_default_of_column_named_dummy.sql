-- https://github.com/ClickHouse/ClickHouse/issues/142366: a column named `_dummy` gets its DEFAULT, the same as its renamed twin.

DROP TABLE IF EXISTS t_dummy_number;
DROP TABLE IF EXISTS t_twin_number;
DROP TABLE IF EXISTS t_dummy_string;
DROP TABLE IF EXISTS t_twin_string;
DROP TABLE IF EXISTS t_dummy_two;
DROP TABLE IF EXISTS t_twin_two;
DROP TABLE IF EXISTS t_dummy_read;
DROP TABLE IF EXISTS t_twin_read;

SELECT 'number';
CREATE TABLE t_dummy_number (_dummy UInt8 DEFAULT 42) ENGINE = Memory;
CREATE TABLE t_twin_number (x UInt8 DEFAULT 42) ENGINE = Memory;

INSERT INTO t_dummy_number FORMAT JSONEachRow {} {"_dummy":7};

INSERT INTO t_twin_number FORMAT JSONEachRow {} {"x":7};

SELECT _dummy FROM t_dummy_number ORDER BY _dummy;
SELECT x FROM t_twin_number ORDER BY x;

SELECT 'string';
CREATE TABLE t_dummy_string (_dummy String DEFAULT 'hello') ENGINE = Memory;
CREATE TABLE t_twin_string (x String DEFAULT 'hello') ENGINE = Memory;

INSERT INTO t_dummy_string FORMAT JSONEachRow {};

INSERT INTO t_twin_string FORMAT JSONEachRow {};

SELECT _dummy FROM t_dummy_string;
SELECT x FROM t_twin_string;

SELECT 'two prefixed names';
CREATE TABLE t_dummy_two (_dummy UInt8 DEFAULT 42, __dummy UInt8 DEFAULT 43) ENGINE = Memory;
CREATE TABLE t_twin_two (x UInt8 DEFAULT 42, y UInt8 DEFAULT 43) ENGINE = Memory;

INSERT INTO t_dummy_two FORMAT JSONEachRow {};

INSERT INTO t_twin_two FORMAT JSONEachRow {};

SELECT _dummy, __dummy FROM t_dummy_two;
SELECT x, y FROM t_twin_two;

SELECT 'default reads the column';
CREATE TABLE t_dummy_read (x UInt8 DEFAULT _dummy + 1, _dummy UInt8 MATERIALIZED 42) ENGINE = Memory;
CREATE TABLE t_twin_read (x UInt8 DEFAULT y + 1, y UInt8 MATERIALIZED 42) ENGINE = Memory;

INSERT INTO t_dummy_read FORMAT JSONEachRow {};

INSERT INTO t_twin_read FORMAT JSONEachRow {};

SELECT x, _dummy FROM t_dummy_read;
SELECT x, y FROM t_twin_read;

SELECT 'format';
SELECT * FROM format(JSONEachRow, '_dummy UInt8 DEFAULT 42', '{}');
SELECT * FROM format(JSONEachRow, 'x UInt8 DEFAULT 42', '{}');

SELECT 'subset read';
INSERT INTO FUNCTION file(currentDatabase() || '_06251.jsonl', JSONEachRow, 'z UInt8') SELECT 7 SETTINGS engine_file_truncate_on_insert = 1;
SELECT x FROM file(currentDatabase() || '_06251.jsonl', JSONEachRow, 'z UInt8, _dummy UInt8 DEFAULT 42, x UInt8 DEFAULT _dummy + 1'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT x FROM file(currentDatabase() || '_06251.jsonl', JSONEachRow, 'z UInt8, y UInt8 DEFAULT 42, x UInt8 DEFAULT y + 1'); -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_dummy_number;
DROP TABLE t_twin_number;
DROP TABLE t_dummy_string;
DROP TABLE t_twin_string;
DROP TABLE t_dummy_two;
DROP TABLE t_twin_two;
DROP TABLE t_dummy_read;
DROP TABLE t_twin_read;
