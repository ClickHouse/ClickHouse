-- Tags: no-fasttest
-- Tag no-fasttest: the MongoDB storage is not built in the Fast test build.

-- The two bounds of a range on a `String` column are pushed down to MongoDB as one filter, but only for
-- a column that MongoDB compares itself. An `ALIAS` column is absent from the documents, so a range on it
-- must not be pushed down: the storage refuses the query, or reads the whole collection when the
-- restriction on unsupported queries is switched off.
-- The host is unreachable: ALL_CONNECTION_TRIES_FAILED means that the query was built, NOT_IMPLEMENTED
-- means that the storage refused to translate the condition.

DROP TABLE IF EXISTS mongo_alias_06564;
CREATE TABLE mongo_alias_06564 (s String, a Nullable(String) ALIAS lower(s))
ENGINE = MongoDB('127.0.0.1:1', 'db', 'c', '', '');

SELECT s FROM mongo_alias_06564 WHERE a > 'x' AND a < 'z'
SETTINGS mongodb_throw_on_unsupported_query = 1; -- { serverError NOT_IMPLEMENTED }

SELECT s FROM mongo_alias_06564 WHERE a > 'x' AND a < 'z'
SETTINGS mongodb_throw_on_unsupported_query = 0; -- { serverError ALL_CONNECTION_TRIES_FAILED }

-- The same range on a stored column is translated.
SELECT s FROM mongo_alias_06564 WHERE s > 'x' AND s < 'z'
SETTINGS mongodb_throw_on_unsupported_query = 1; -- { serverError ALL_CONNECTION_TRIES_FAILED }

DROP TABLE mongo_alias_06564;
