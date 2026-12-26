-- The Mongo dialect keeps a boolean field apart from a number among the results of `$cond`,
-- `$switch` and `$ifNull` and in array expressions, rejects such a boolean in arithmetic, does not
-- take different decimals held by a nested `Dynamic` for equal ones, rejects `$inc` of a `Dynamic`
-- field holding a boolean, and rejects a date that its column does not hold exactly.

SET enable_mongo_dialect = 1;

CREATE TABLE mongo_field_booleans (id UInt8, b Bool) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_field_booleans VALUES (1, true);

SET dialect = 'mongo';
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "c": {"$cond": [false, "$b", 2]}, "s": {"$switch": {"branches": [{"case": false, "then": "$b"}], "default": 2}}}}]);
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "c": {"$cond": [true, "$b", 2]}, "i": {"$ifNull": ["$id", 5]}, "j": {"$ifNull": ["$b", 5]}, "k": {"$ifNull": [null, "$b"]}}}]);
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "a": [{"$cond": [true, "$b", "$b"]}, 2]}}]);
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "a": [{"$ifNull": ["$b", false]}, 2]}}]);
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "a": [{"$add": ["$id", 1]}, 2], "m": {"$map": {"input": [{"$ifNull": ["$b", false]}, 2], "in": {"$toString": "$$this"}}}}}]);
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$ifNull": [true, false]}, 1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [true, "$b", 2]}, 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [true, "$b", "$b"]}, 1]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$ifNull": ["$b", 1]}, 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_field_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [false, "$b", 2]}, 1]}, "y": {"$add": [{"$ifNull": ["$id", 1]}, 1]}}}]);
SET dialect = 'clickhouse';

CREATE TABLE mongo_nested_dynamic_decimals (id UInt8, a Dynamic, b Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_nested_dynamic_decimals SELECT 1,
    CAST([[CAST(toDecimal128('0.123456789012345678901', 21), 'Dynamic')]], 'Dynamic'),
    CAST([[CAST(toDecimal128('0.123456789012345678902', 21), 'Dynamic')]], 'Dynamic');
INSERT INTO mongo_nested_dynamic_decimals SELECT 2,
    CAST([[CAST(toDecimal128('0.123456789012345678901', 21), 'Dynamic')]], 'Dynamic'),
    CAST([[CAST(toDecimal128('0.123456789012345678901', 21), 'Dynamic')]], 'Dynamic');
INSERT INTO mongo_nested_dynamic_decimals SELECT 3, CAST([[CAST(CAST(7, 'Int64'), 'Dynamic')]], 'Dynamic'), CAST([[7]], 'Dynamic');

SET dialect = 'mongo';
db.mongo_nested_dynamic_decimals.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1, "same": {"$eq": ["$a", "$b"]}}}]);
SET dialect = 'clickhouse';

SET mutations_sync = 2;
CREATE TABLE mongo_dynamic_increment (id UInt8, x Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_increment SELECT 1, CAST(true, 'Dynamic');
INSERT INTO mongo_dynamic_increment SELECT 2, CAST(CAST(5, 'Int64'), 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_increment.updateMany({"id": 2}, {"$inc": {"x": 1}});
db.mongo_dynamic_increment.updateMany({"id": 1}, {"$inc": {"x": 1}}); -- { serverError UNFINISHED }
SET dialect = 'clickhouse';
KILL MUTATION WHERE database = currentDatabase() AND table = 'mongo_dynamic_increment' AND NOT is_done SYNC FORMAT Null;
SELECT id, x, dynamicType(x) FROM mongo_dynamic_increment ORDER BY id;

CREATE TABLE mongo_date_precision (id UInt8, x DateTime('UTC'), d Date) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_date_precision VALUES (1, 0, 0);

SET dialect = 'mongo';
db.mongo_date_precision.updateMany({}, {"$set": {"x": {"$date": {"$numberLong": "1500"}}}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_date_precision.updateMany({}, {"$set": {"d": {"$date": "2020-01-02T03:04:05Z"}}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_date_precision.insertOne({"id": 2, "x": {"$date": {"$numberLong": "2500"}}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_date_precision.updateMany({}, {"$set": {"x": {"$date": {"$numberLong": "3000"}}, "d": {"$date": "2020-01-02T00:00:00Z"}}});
db.mongo_date_precision.insertOne({"id": 3, "x": {"$date": {"$numberLong": "2000"}}});
SET dialect = 'clickhouse';
SELECT id, toUnixTimestamp(x), d FROM mongo_date_precision ORDER BY id;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'mongo_date_precision';
