DROP DICTIONARY IF EXISTS re_dict;
DROP TABLE IF EXISTS re_src;

CREATE TABLE re_src (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO re_src VALUES (1, 0, 'foo', ['a', 'b'], ['A', 'B']);

CREATE DICTIONARY re_dict (regexp String, a String, b String)
PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 're_src'))
LAYOUT(REGEXP_TREE)
LIFETIME(0);

-- The key stays constant while the defaults vary by row.
SELECT dictGetOrDefault('re_dict', ('a', 'b'), 'foo', (toString(number), toString(number + 1)))
FROM numbers(2) ORDER BY number;

SELECT dictGetOrDefault('re_dict', ('a', 'b'), 'bar', (toString(number), toString(number + 1)))
FROM numbers(2) ORDER BY number SETTINGS short_circuit_function_evaluation = 'enable';

SELECT dictGetOrDefault('re_dict', 'a', 'bar', toString(number))
FROM numbers(2) ORDER BY number SETTINGS short_circuit_function_evaluation = 'disable';

DROP DICTIONARY re_dict;
DROP TABLE re_src;
