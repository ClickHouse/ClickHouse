-- The Mongo dialect rejects a decimal product that does not fit its type: ClickHouse does not check the
-- multiplication of 128-bit decimals, so `9e37 * 2` would wrap around to a negative number, and a
-- `deleteMany` comparing it with `0` would delete the document. The result that fits is kept, and
-- so is the document. A computed boolean of a projection is a `Bool`, as in Mongo, so a later `$sum`
-- ignores it and `$push` collects `true`, also for `$addFields`, a `find` projection and `$sortByCount`.
-- The Mongo queries are not interleaved with comments, which the dialect does not parse.

DROP TABLE IF EXISTS mongo_decimal_overflow;
DROP TABLE IF EXISTS mongo_wide_integer_overflow;
DROP TABLE IF EXISTS mongo_project_bool;

CREATE TABLE mongo_decimal_overflow (v Decimal128(0)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_decimal_overflow VALUES ('9e37');
CREATE TABLE mongo_wide_integer_overflow (v Int128) ENGINE = Memory;
INSERT INTO mongo_wide_integer_overflow VALUES (170141183460469231731687303715884105727);
CREATE TABLE mongo_project_bool (x Int32) ENGINE = Memory;
INSERT INTO mongo_project_bool VALUES (1);

SET mutations_sync = 2;
SET enable_mongo_dialect = 1;
SET dialect = 'mongo';
db.mongo_decimal_overflow.aggregate([{"$project": {"_id": 0, "x": {"$multiply": ["$v", 1]}, "y": {"$add": ["$v", 1, -1]}, "z": {"$subtract": ["$v", 1]}}}]);
db.mongo_decimal_overflow.aggregate([{"$project": {"_id": 0, "x": {"$multiply": ["$v", 2]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_decimal_overflow.aggregate([{"$project": {"_id": 0, "x": {"$multiply": ["$v", "$v"]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_decimal_overflow.deleteMany({"$expr": {"$lt": [{"$multiply": ["$v", 2]}, 0]}}); -- { serverError UNFINISHED }
db.mongo_wide_integer_overflow.aggregate([{"$project": {"_id": 0, "x": {"$add": ["$v", -1]}}}]);
db.mongo_wide_integer_overflow.aggregate([{"$project": {"_id": 0, "x": {"$add": ["$v", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_wide_integer_overflow.aggregate([{"$project": {"_id": 0, "x": {"$subtract": [0, {"$add": ["$v", "$v"]}]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_project_bool.aggregate([{"$project": {"b": {"$eq": ["$x", 1]}}}, {"$group": {"_id": null, "total": {"$sum": "$b"}, "values": {"$push": "$b"}}}]);
db.mongo_project_bool.aggregate([{"$addFields": {"b": {"$gt": ["$x", 0]}, "n": {"$add": ["$x", 1]}}}, {"$project": {"_id": 0, "b": 1, "n": 1, "t": {"$toString": "$b"}}}]);
db.mongo_project_bool.aggregate([{"$project": {"_id": 0, "doc": {"inner": {"$lt": ["$x", 0]}}}}]);
db.mongo_project_bool.find({}, {"_id": 0, "b": {"$eq": ["$x", 1]}});
db.mongo_project_bool.aggregate([{"$sortByCount": {"$eq": ["$x", 1]}}]);
SET dialect = 'clickhouse';

KILL MUTATION WHERE database = currentDatabase() AND table = 'mongo_decimal_overflow' AND NOT is_done SYNC FORMAT Null;
SELECT count() FROM mongo_decimal_overflow;

DROP TABLE mongo_decimal_overflow;
DROP TABLE mongo_wide_integer_overflow;
DROP TABLE mongo_project_bool;
