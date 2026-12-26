-- A Redis source returns the key and one value, so it has nothing to fill the columns of a range from.
-- It used to write the value of Redis into the first column of the range, whatever the type of that column.
-- The definition is rejected before any connection, so no Redis server is needed.

DROP DICTIONARY IF EXISTS d_range_int;
DROP DICTIONARY IF EXISTS d_range_enum;
DROP DICTIONARY IF EXISTS d_range_enum_hash_map;

CREATE DICTIONARY d_range_int (id UInt64, s Int64, e Int64, v String)
PRIMARY KEY id
SOURCE(REDIS(host '127.0.0.1' port 1 storage_type 'simple'))
LAYOUT(RANGE_HASHED()) RANGE(MIN s MAX e) LIFETIME(0);

SELECT dictGet('d_range_int', 'v', toUInt64(1), toInt64(1)); -- { serverError INVALID_CONFIG_PARAMETER }

CREATE DICTIONARY d_range_enum (id UInt64, s Enum8('a' = 1), e Enum8('a' = 1), v String)
PRIMARY KEY id
SOURCE(REDIS(host '127.0.0.1' port 1 storage_type 'simple'))
LAYOUT(RANGE_HASHED()) RANGE(MIN s MAX e) LIFETIME(0);

SELECT dictGet('d_range_enum', 'v', toUInt64(1), CAST('a' AS Enum8('a' = 1))); -- { serverError INVALID_CONFIG_PARAMETER }

CREATE DICTIONARY d_range_enum_hash_map (k1 String, k2 String, s Enum16('a' = 1), e Enum16('a' = 1), v String)
PRIMARY KEY k1, k2
SOURCE(REDIS(host '127.0.0.1' port 1 storage_type 'hash_map'))
LAYOUT(COMPLEX_KEY_RANGE_HASHED()) RANGE(MIN s MAX e) LIFETIME(0);

SELECT dictGet('d_range_enum_hash_map', 'v', ('x', 'y'), CAST('a' AS Enum16('a' = 1))); -- { serverError INVALID_CONFIG_PARAMETER }

SELECT name, last_exception LIKE '%Redis source does not support dictionaries with a range%'
FROM system.dictionaries
WHERE database = currentDatabase()
ORDER BY name;

DROP DICTIONARY d_range_int;
DROP DICTIONARY d_range_enum;
DROP DICTIONARY d_range_enum_hash_map;
