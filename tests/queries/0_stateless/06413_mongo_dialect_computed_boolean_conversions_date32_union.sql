-- The Mongo dialect converts a computed boolean by `$toString` to "true" or "false", as a boolean
-- field, so a `deleteMany` comparing it with "1" deletes nothing, and rejects it in `$toDate`, as a
-- boolean field. A `$unionWith` or a `$rename` of a `Date32` with a `DateTime` is rejected even in
-- `UTC`: their common type is a `DateTime64(0)` in the time zone of the session, which would change
-- the instant of the date. The Mongo queries are not interleaved with comments, which the dialect
-- does not parse.

DROP TABLE IF EXISTS mongo_bool_conversion;
DROP TABLE IF EXISTS mongo_union_date32;
DROP TABLE IF EXISTS mongo_union_utc_timestamp;
DROP TABLE IF EXISTS mongo_union_utc_timestamp64;
DROP TABLE IF EXISTS mongo_rename_date32;

CREATE TABLE mongo_bool_conversion (x Int32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_bool_conversion VALUES (1);
CREATE TABLE mongo_union_date32 (v Date32) ENGINE = Memory;
CREATE TABLE mongo_union_utc_timestamp (v DateTime('UTC')) ENGINE = Memory;
CREATE TABLE mongo_union_utc_timestamp64 (v DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO mongo_union_date32 VALUES ('2020-01-01');
INSERT INTO mongo_union_utc_timestamp VALUES ('2020-01-01 12:00:00');
INSERT INTO mongo_union_utc_timestamp64 VALUES ('2020-01-01 12:00:00');
CREATE TABLE mongo_rename_date32 (source Date32, target DateTime('UTC')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_rename_date32 VALUES ('2020-01-01', '2020-01-02 12:00:00');

SET mutations_sync = 2;
SET session_timezone = 'Asia/Tokyo';
SET enable_mongo_dialect = 1;
SET dialect = 'mongo';
db.mongo_bool_conversion.aggregate([{"$project": {"_id": 0, "computed": {"$toString": {"$eq": ["$x", 1]}}, "literal": {"$toString": true}, "number": {"$toString": "$x"}}}]);
db.mongo_bool_conversion.deleteMany({"$expr": {"$eq": [{"$toString": {"$eq": ["$x", 1]}}, "1"]}});
db.mongo_bool_conversion.aggregate([{"$project": {"_id": 0, "d": {"$toDate": {"$eq": ["$x", 1]}}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_bool_conversion.aggregate([{"$project": {"_id": 0, "d": {"$toDate": true}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_bool_conversion.aggregate([{"$project": {"_id": 0, "d": {"$toDate": "$x"}}}]);
db.mongo_union_date32.aggregate([{"$unionWith": "mongo_union_utc_timestamp"}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_date32.aggregate([{"$project": {"_id": 0, "w": "$v"}}, {"$unionWith": {"coll": "mongo_union_utc_timestamp", "pipeline": [{"$project": {"_id": 0, "w": "$v"}}]}}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_date32.aggregate([{"$unionWith": "mongo_union_utc_timestamp64"}, {"$project": {"_id": 0, "ms": {"$toLong": "$v"}}}, {"$sort": {"ms": 1}}]);
db.mongo_rename_date32.updateMany({}, {"$rename": {"source": "target"}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SET dialect = 'clickhouse';

SELECT count() FROM mongo_bool_conversion;
SELECT * FROM mongo_rename_date32;

DROP TABLE mongo_bool_conversion;
DROP TABLE mongo_union_date32;
DROP TABLE mongo_union_utc_timestamp;
DROP TABLE mongo_union_utc_timestamp64;
DROP TABLE mongo_rename_date32;
