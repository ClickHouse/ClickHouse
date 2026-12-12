-- The Mongo dialect compares a `$numberDecimal` held by a `Dynamic` field, which a wire insert
-- infers for a field whose first value is `null`, by value with the other numbers: in `$eq` and
-- `$ne` of `$expr`, `$in` and `$addToSet`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_dynamic_decimal (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_decimal SELECT 1, CAST(CAST('7.0', 'Decimal(38, 1)'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 2, CAST(CAST('7.5', 'Decimal(38, 1)'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 3, CAST(CAST('0.1', 'Decimal(38, 1)'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 4, CAST(CAST('1.2345678901234567890123', 'Decimal(38, 22)'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 5, CAST(CAST('-12345678901234567890', 'Decimal(38, 0)'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 6, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 7, CAST('7', 'Dynamic');
INSERT INTO mongo_dynamic_decimal SELECT 8, CAST(NULL, 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_decimal.find({"$expr": {"$eq": ["$v", 7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_decimal.find({"$expr": {"$eq": ["$v", 7.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_decimal.find({"$expr": {"$eq": ["$v", 0.1]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_decimal.find({"$expr": {"$eq": ["$v", {"$numberDecimal": "7"}]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_decimal.find({"v": {"$in": [7, 1.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_decimal.aggregate([{"$group": {"_id": null, "s": {"$addToSet": "$v"}}}, {"$project": {"_id": 0, "n": {"$size": "$s"}}}]);
db.mongo_dynamic_decimal.deleteMany({"$expr": {"$ne": ["$v", 7]}});
SET dialect = 'clickhouse';
SELECT id, v, dynamicType(v) FROM mongo_dynamic_decimal ORDER BY id;
