-- A direct dictionary keeps no data in memory and goes to the source during the processing of a
-- request (the `direct` layout documentation in src/Dictionaries/DirectDictionary.cpp). Two clauses
-- of CREATE DICTIONARY therefore do not apply to the direct layouts and are rejected:
--   * RANGE: range_min and range_max belong to the range_hashed layout
--     (docs/reference/statements/create/dictionary/layouts/range-hashed.mdx),
--   * LIFETIME: the update interval of a dictionary that is held in memory
--     (docs/reference/statements/create/dictionary/lifetime.mdx).
-- dictionary_lazy_load = 0 is pinned on every dictionary below so that a definition is loaded, and a
-- rejected one refused, by CREATE DICTIONARY itself, whatever the server setting
-- dictionaries_lazy_load is.

CREATE TABLE direct_layout_source (id UInt64, range_start UInt64, range_end UInt64, value String) ENGINE = Memory;
INSERT INTO direct_layout_source VALUES (1, 0, 10, 'one');

-- A well-formed direct dictionary over that source answers a lookup.
CREATE DICTIONARY direct_plain (id UInt64, range_start UInt64, range_end UInt64, value String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'direct_layout_source' DB currentDatabase()))
LAYOUT(DIRECT())
SETTINGS(dictionary_lazy_load = 0);

SELECT dictGet('direct_plain', 'value', 1::UInt64);
SELECT dictHas('direct_plain', 1::UInt64), dictHas('direct_plain', 2::UInt64);

-- The same definition with a RANGE clause is refused: the range elements are for range_hashed.
CREATE DICTIONARY direct_with_range (id UInt64, range_start UInt64, range_end UInt64, value String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'direct_layout_source' DB currentDatabase()))
LAYOUT(DIRECT())
RANGE(MIN range_start MAX range_end)
SETTINGS(dictionary_lazy_load = 0); -- { serverError BAD_ARGUMENTS }

-- A LIFETIME clause is redundant for a direct layout. complex_key_direct is used for this case
-- because for `direct` the CREATE DICTIONARY check in getDictionaryConfigurationFromAST.cpp already
-- refuses LIFETIME before the layout is built.
CREATE DICTIONARY complex_key_direct_with_lifetime (id UInt64, value String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'direct_layout_source' DB currentDatabase()))
LAYOUT(COMPLEX_KEY_DIRECT())
LIFETIME(MIN 0 MAX 0)
SETTINGS(dictionary_lazy_load = 0); -- { serverError BAD_ARGUMENTS }

-- Only the well-formed dictionary exists: neither refused definition was registered.
SELECT name FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;

DROP DICTIONARY direct_plain;
DROP TABLE direct_layout_source;
