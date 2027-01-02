-- Tags: no-fasttest
-- The MongoDB dictionary source is disabled in the fast test build.
-- Selective loading rejects unsupported key types before connecting to MongoDB.

DROP DICTIONARY IF EXISTS d_mongo_decimal_key;
CREATE DICTIONARY d_mongo_decimal_key (k Decimal(9, 2), v String) PRIMARY KEY k
SOURCE(MONGODB(HOST '127.0.0.1' PORT 1 DB 'test' COLLECTION 'd'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT dictGet('d_mongo_decimal_key', 'v', tuple(toDecimal32(1.23, 2))); -- { serverError BAD_ARGUMENTS }
DROP DICTIONARY d_mongo_decimal_key;

DROP DICTIONARY IF EXISTS d_mongo_float_key;
CREATE DICTIONARY d_mongo_float_key (k Float32, v String) PRIMARY KEY k
SOURCE(MONGODB(HOST '127.0.0.1' PORT 1 DB 'test' COLLECTION 'd'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT dictGet('d_mongo_float_key', 'v', tuple(toFloat32(1.5))); -- { serverError BAD_ARGUMENTS }
DROP DICTIONARY d_mongo_float_key;
