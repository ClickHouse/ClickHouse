-- Argument-count validation of dictGet / dictGetOrDefault for a range-key dictionary.
-- Expected behaviour: docs/reference/functions/regular-functions/ext-dict-functions.mdx
-- documents dictGetOrDefault('dict_name', attr_names, id_expr, default_value), and its
-- range-key dictionary example passes the range value as an extra argument after the key.
-- A call that leaves out the range value or the default value is an argument-count error.
-- The same document allows attr_names to be a tuple of column names and the default value
-- to be a tuple of the same size, which is checked here too.

DROP DICTIONARY IF EXISTS argcount_flat_dict;
DROP DICTIONARY IF EXISTS argcount_range_dict;
DROP TABLE IF EXISTS argcount_flat_source;
DROP TABLE IF EXISTS argcount_range_source;

CREATE TABLE argcount_flat_source (id UInt64, v String, w UInt64) ENGINE = Memory;
INSERT INTO argcount_flat_source VALUES (1, 'first', 11);

CREATE DICTIONARY argcount_flat_dict (id UInt64, v String, w UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'argcount_flat_source' DB currentDatabase()))
LAYOUT(FLAT())
LIFETIME(MIN 0 MAX 0);

CREATE TABLE argcount_range_source (id UInt64, start_date Date, end_date Date, v String) ENGINE = Memory;
INSERT INTO argcount_range_source VALUES (1, '2019-05-01', '2019-05-31', 'ranged');

CREATE DICTIONARY argcount_range_dict (id UInt64, start_date Date, end_date Date, v String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'argcount_range_source' DB currentDatabase()))
LAYOUT(RANGE_HASHED())
RANGE(MIN start_date MAX end_date)
LIFETIME(MIN 0 MAX 0);

SELECT 'dictGet on a range-key dictionary';
SELECT dictGet('argcount_range_dict', 'v', toUInt64(1), toDate('2019-05-20'));
-- The range value is missing, so the key is the last argument.
SELECT dictGet('argcount_range_dict', 'v', toUInt64(1)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT 'dictGetOrDefault on a flat dictionary';
SELECT dictGetOrDefault('argcount_flat_dict', 'v', toUInt64(1), 'fallback');
SELECT dictGetOrDefault('argcount_flat_dict', 'v', toUInt64(9), 'fallback');
-- The default value is missing, so the key is the last argument.
SELECT dictGetOrDefault('argcount_flat_dict', 'v', toUInt64(9)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT 'dictGetOrDefault for several attributes at once';
-- attr_names is a tuple of column names, so the default value is a tuple of the same size.
SELECT dictGetOrDefault('argcount_flat_dict', ('v', 'w'), toUInt64(1), ('fallback', toUInt64(22)));
SELECT dictGetOrDefault('argcount_flat_dict', ('v', 'w'), toUInt64(9), ('fallback', toUInt64(22)));

SELECT 'dictGetOrDefault on a range-key dictionary';
SELECT dictGetOrDefault('argcount_range_dict', 'v', toUInt64(1), toDate('2019-05-20'), 'fallback');
SELECT dictGetOrDefault('argcount_range_dict', 'v', toUInt64(1), toDate('2019-07-20'), 'fallback');
-- The default value is missing, so the range value is the last argument.
SELECT dictGetOrDefault('argcount_range_dict', 'v', toUInt64(1), toDate('2019-05-20')); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

DROP DICTIONARY argcount_range_dict;
DROP DICTIONARY argcount_flat_dict;
DROP TABLE argcount_range_source;
DROP TABLE argcount_flat_source;
