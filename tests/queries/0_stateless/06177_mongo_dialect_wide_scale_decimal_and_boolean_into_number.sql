-- The Mongo dialect does not take a decimal held by a `Dynamic` whose scale is above 38 for the
-- truncated `Decimal(76, 38)` of it, and rejects a boolean assigned to or inserted into a column
-- of numbers instead of storing it as `1`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_wide_decimal (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_wide_decimal SELECT 1, CAST(toDecimal256('1e-50', 50), 'Dynamic');
INSERT INTO mongo_wide_decimal SELECT 2, CAST(toDecimal256('7', 50), 'Dynamic');
INSERT INTO mongo_wide_decimal SELECT 3, CAST(CAST(0, 'Int64'), 'Dynamic');

SET dialect = 'mongo';
db.mongo_wide_decimal.find({"$expr": {"$eq": ["$v", 0]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_wide_decimal.find({"$expr": {"$ne": ["$v", 0]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_wide_decimal.find({"$expr": {"$in": ["$v", [0, 5]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_wide_decimal.deleteMany({"$expr": {"$eq": ["$v", 0]}});
SET dialect = 'clickhouse';
SELECT 'decimal', id FROM mongo_wide_decimal ORDER BY id;

CREATE TABLE mongo_boolean_into_number (id UInt8, x Int32, f Float64, d Decimal(38, 2), a Array(Int32), b Bool, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_boolean_into_number VALUES (1, 9, 1.5, 2.5, [1], false, 3);

SET dialect = 'mongo';
db.mongo_boolean_into_number.updateMany({}, {"$set": {"x": true}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.updateMany({}, {"$set": {"f": false}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.updateMany({}, {"$set": {"d": true}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.updateMany({}, {"$set": {"a": [2, true]}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.updateMany({}, {"$push": {"a": true}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.insertOne({"id": 2, "x": true}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_into_number.updateMany({}, {"$set": {"b": true, "v": true}});
SET dialect = 'clickhouse';
SELECT 'boolean', id, x, f, d, a, b, v, dynamicType(v) FROM mongo_boolean_into_number ORDER BY id;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'mongo_boolean_into_number';
