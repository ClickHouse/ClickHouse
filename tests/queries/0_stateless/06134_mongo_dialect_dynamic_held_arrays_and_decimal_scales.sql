-- The Mongo dialect looks into an array held by a `Dynamic` field, which a wire insert infers for a
-- field whose first value is `null`, in equality filters and `$in`, and compares a decimal held by a
-- `Dynamic` by value with numbers of any type and decimals of any scale.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_dynamic_array (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_array SELECT * FROM format(JSONEachRow, 'id UInt8, v Dynamic', '{"id":1,"v":null}\n{"id":2,"v":[1,2]}\n{"id":3,"v":["a","b"]}\n{"id":4,"v":3}');
INSERT INTO mongo_dynamic_array SELECT 5, CAST([toDecimal32('2', 1)], 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_array.find({"v": 2}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_array.find({"v": {"$eq": "b"}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_array.find({"v": {"$in": [2, 3]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_array.find({"v": {"$nin": [2, "a"]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_array.find({"v": null}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_array.deleteMany({"v": {"$ne": 2}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_dynamic_array ORDER BY id;

CREATE TABLE mongo_dynamic_scale (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_scale SELECT 1, CAST(toDecimal32('7', 0), 'Dynamic');
INSERT INTO mongo_dynamic_scale SELECT 2, CAST(CAST('0.12345678901234567890', 'Decimal128(20)'), 'Dynamic');
INSERT INTO mongo_dynamic_scale SELECT 3, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_scale SELECT 4, CAST('7', 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_scale.find({"v": 7}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.find({"v": {"$in": [7, 1.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.find({"v": {"$numberDecimal": "0.123456789012345678900"}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.find({"$expr": {"$eq": ["$v", {"$numberDecimal": "0.123456789012345678900"}]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.find({"$expr": {"$ne": ["$v", {"$numberDecimal": "0.123456789012345678900"}]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.find({"v": "7"}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_scale.deleteMany({"v": {"$ne": 7}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_dynamic_scale ORDER BY id;
