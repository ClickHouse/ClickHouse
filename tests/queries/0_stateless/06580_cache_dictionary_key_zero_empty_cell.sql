-- A lookup of key 0 in a cache dictionary must not match an empty cell.

CREATE TABLE src (id UInt64, s String, n Nullable(String), a Array(UInt64)) ENGINE = Memory;
INSERT INTO src VALUES (1, 'one', 'one', [1]);

-- The lifetime is larger than the current Unix time.
CREATE DICTIONARY dict (id UInt64, s String, n Nullable(String), a Array(UInt64))
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 1000))
LIFETIME(2000000000);

CREATE DICTIONARY dict_read_expired (id UInt64, s String, n Nullable(String), a Array(UInt64))
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 1000 ALLOW_READ_EXPIRED_KEYS 1))
LIFETIME(2000000000);

SELECT 'another key is cached';
SELECT dictGet('dict_read_expired', 's', 1::UInt64), dictHas('dict_read_expired', 1::UInt64);
SELECT dictGet('dict_read_expired', 's', 0::UInt64), dictHas('dict_read_expired', 0::UInt64);

SELECT 'the cache is empty';
SELECT dictGet('dict', ('n', 'a'), 0::UInt64);

SELECT 'the absence of key 0 is cached';
INSERT INTO src VALUES (0, 'zero', 'zero', [0]);
SELECT dictGet('dict', ('n', 'a'), 0::UInt64), dictHas('dict', 0::UInt64);

DROP DICTIONARY dict;
DROP DICTIONARY dict_read_expired;
DROP TABLE src;
