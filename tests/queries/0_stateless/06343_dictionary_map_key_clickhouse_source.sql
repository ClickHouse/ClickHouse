-- https://github.com/ClickHouse/ClickHouse/issues/143538
-- A `Map` key of a dictionary is written into the query to a ClickHouse source as an expression the parser reads.

DROP DICTIONARY IF EXISTS d_06343;
DROP TABLE IF EXISTS t_06343;

CREATE TABLE t_06343 (k Map(String, UInt8), v UInt8) ENGINE = Memory;
INSERT INTO t_06343 VALUES ({'a': 1}, 7), ({'b''c': 2, 'd': 3}, 8);

CREATE DICTIONARY d_06343 (k Map(String, UInt8), v UInt8)
PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 't_06343'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT dictGet('d_06343', 'v', tuple(k)) FROM t_06343 ORDER BY v;

DROP DICTIONARY d_06343;
DROP TABLE t_06343;
