-- The Mongo dialect truncates a decimal for `$toDate` exactly, skips a computed boolean in the
-- numeric accumulators and keeps it a boolean in the collecting ones, reads the values of a
-- `Variant` by the types they hold, and rejects a `$rename` or a `$unionWith` that would move a
-- `Date` into a timestamp of another time zone than UTC, which would change its instant. A `Date`
-- into a timestamp in UTC keeps its instant, and is allowed. The Mongo queries are not interleaved
-- with comments, which the dialect does not parse.

DROP TABLE IF EXISTS mongo_date_probe;
DROP TABLE IF EXISTS mongo_bool_acc;
DROP TABLE IF EXISTS mongo_variant_probe;
DROP TABLE IF EXISTS mongo_rename_date;
DROP TABLE IF EXISTS mongo_rename_date_utc;
DROP TABLE IF EXISTS mongo_union_date;
DROP TABLE IF EXISTS mongo_union_datetime;
DROP TABLE IF EXISTS mongo_union_utc;

CREATE TABLE mongo_date_probe (id UInt8) ENGINE = Memory;
INSERT INTO mongo_date_probe VALUES (1);
CREATE TABLE mongo_bool_acc (x Int32) ENGINE = Memory;
INSERT INTO mongo_bool_acc VALUES (1), (2);
CREATE TABLE mongo_variant_probe (id UInt8, v Variant(UInt64, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_variant_probe VALUES (1, 0::UInt64), (2, 2::UInt64), (3, 'abc');
CREATE TABLE mongo_rename_date (source Date, target DateTime('Asia/Tokyo')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_rename_date VALUES ('2020-01-01', '2020-01-02 12:00:00');
CREATE TABLE mongo_rename_date_utc (source Date, target DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_rename_date_utc VALUES ('2020-01-01', '2020-01-02 12:00:00');
CREATE TABLE mongo_union_date (v Date) ENGINE = Memory;
CREATE TABLE mongo_union_datetime (v DateTime('Asia/Tokyo')) ENGINE = Memory;
CREATE TABLE mongo_union_utc (v DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO mongo_union_date VALUES ('2020-01-01');
INSERT INTO mongo_union_datetime VALUES ('2020-01-01 12:00:00');
INSERT INTO mongo_union_utc VALUES ('2020-01-01 12:00:00');

SET mutations_sync = 2;
SET enable_mongo_dialect = 1;
SET dialect = 'mongo';
db.mongo_date_probe.aggregate([{"$project": {"_id": 0, "d": {"$toDate": {"$numberDecimal": "1500.99999999999999999"}}, "n": {"$toDate": {"$numberDecimal": "-1500.99999999999999999"}}, "f": {"$toDate": 1500.7}}}]);
db.mongo_bool_acc.aggregate([{"$group": {"_id": null, "s": {"$sum": {"$eq": ["$x", 1]}}, "a": {"$avg": {"$eq": ["$x", 1]}}, "p": {"$push": {"$eq": ["$x", 1]}}, "f": {"$first": {"$eq": ["$x", 1]}}, "m": {"$max": {"$eq": ["$x", 1]}}}}]);
db.mongo_variant_probe.find({"$expr": "$v"}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_variant_probe.aggregate([{"$group": {"_id": null, "s": {"$sum": "$v"}, "a": {"$avg": "$v"}}}]);
db.mongo_variant_probe.deleteMany({"$expr": "$v"});
db.mongo_rename_date.updateMany({}, {"$rename": {"source": "target"}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_rename_date_utc.updateMany({}, {"$rename": {"source": "target"}});
db.mongo_union_date.aggregate([{"$unionWith": "mongo_union_datetime"}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_date.aggregate([{"$project": {"_id": 0, "w": "$v"}}, {"$unionWith": {"coll": "mongo_union_datetime", "pipeline": [{"$project": {"_id": 0, "w": "$v"}}]}}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_date.aggregate([{"$unionWith": "mongo_union_utc"}, {"$project": {"_id": 0, "ms": {"$toLong": "$v"}}}, {"$sort": {"ms": 1}}]);
db.mongo_union_date.aggregate([{"$project": {"_id": 0, "w": "$v"}}, {"$unionWith": {"coll": "mongo_union_utc", "pipeline": [{"$project": {"_id": 0, "w": "$v"}}]}}, {"$project": {"ms": {"$toLong": "$w"}}}, {"$sort": {"ms": 1}}]);
SET dialect = 'clickhouse';

SELECT id FROM mongo_variant_probe ORDER BY id;
SELECT * FROM mongo_rename_date;
SELECT source, target FROM mongo_rename_date_utc;

DROP TABLE mongo_date_probe;
DROP TABLE mongo_bool_acc;
DROP TABLE mongo_variant_probe;
DROP TABLE mongo_rename_date;
DROP TABLE mongo_rename_date_utc;
DROP TABLE mongo_union_date;
DROP TABLE mongo_union_datetime;
DROP TABLE mongo_union_utc;
