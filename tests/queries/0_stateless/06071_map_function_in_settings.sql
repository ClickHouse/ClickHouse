-- The value of a setting of type Map can be written as a call of the function `map`,
-- the same as in curly braces: https://github.com/ClickHouse/ClickHouse/issues/75065

DROP TABLE IF EXISTS t_map_setting;
CREATE TABLE t_map_setting (x UInt32, y String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_map_setting VALUES (1, 'a'), (2, 'bb'), (3, 'ccc'), (4, 'dddd');

-- { echoOn }

SELECT * FROM t_map_setting ORDER BY x SETTINGS additional_table_filters = {'t_map_setting': 'x != 2'};
SELECT * FROM t_map_setting ORDER BY x SETTINGS additional_table_filters = map('t_map_setting', 'x != 2');
SELECT * FROM t_map_setting ORDER BY x SETTINGS additional_table_filters = map('other_table', 'x != 3', 't_map_setting', 'x > 2'), max_threads = 1;
SELECT * FROM t_map_setting ORDER BY x SETTINGS additional_table_filters = map();
SELECT getSetting('additional_table_filters') SETTINGS additional_table_filters = map('a', 'b', 'c', 'd');

SET additional_table_filters = map('t_map_setting', 'x = 4');
SELECT getSetting('additional_table_filters');
SELECT * FROM t_map_setting ORDER BY x;
SET additional_table_filters = map();
SELECT getSetting('additional_table_filters');
SELECT count() FROM t_map_setting;

-- It is formatted the same as the value in curly braces.
SELECT formatQuery($$SELECT 1 SETTINGS additional_table_filters = map('a', 'b', 'c', 'd'), max_threads = 1$$);
SELECT formatQuery($$SET http_response_headers = map('Content-Type', 'image/png')$$);
SELECT formatQuery($$SET additional_table_filters = map()$$);
SELECT formatQuery($$CREATE TABLE t (x UInt8) ENGINE = Memory SETTINGS some_setting = map('a', 'b')$$);

-- The arguments are pairs of string literals.
SELECT 1 SETTINGS additional_table_filters = map('a'); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map('a', 'b', 'c'); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map('a', 'b',); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map('a': 'b'); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map('a', 1); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map(1, 'b'); -- { clientError SYNTAX_ERROR }
SELECT 1 SETTINGS additional_table_filters = map('a', concat('b', 'c')); -- { clientError SYNTAX_ERROR }

-- { echoOff }

DROP TABLE t_map_setting;
