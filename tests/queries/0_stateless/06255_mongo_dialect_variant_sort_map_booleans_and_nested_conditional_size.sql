-- The Mongo dialect sorts a `Variant` field in the BSON order of its values, as it sorts a `Dynamic`
-- one, keeps the booleans of the body of `$map`, and translates conditionals nested through other
-- operators into a query whose size grows linearly with the nesting.

SET enable_mongo_dialect = 1;

CREATE TABLE mongo_variant_sort (id Int32, v Variant(UInt64, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_variant_sort SELECT 1, toUInt64(1);
INSERT INTO mongo_variant_sort SELECT 2, 'alpha';
INSERT INTO mongo_variant_sort SELECT 3, NULL;
INSERT INTO mongo_variant_sort SELECT 4, toUInt64(0);

CREATE TABLE mongo_map_bool (id UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_map_bool VALUES (1);

CREATE TABLE mongo_cond_growth (b Bool) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_cond_growth VALUES (true);

SET dialect = 'mongo';
db.mongo_variant_sort.aggregate([{"$sort": {"v": 1}}, {"$project": {"_id": 0, "id": 1}}]);
db.mongo_variant_sort.aggregate([{"$sort": {"v": -1}}, {"$project": {"_id": 0, "id": 1}}]);
db.mongo_variant_sort.find({}, {"_id": 0, "id": 1}).sort({"v": 1});

db.mongo_map_bool.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": [1, 2], "as": "x", "in": {"$eq": ["$$x", 1]}}}}}]);
db.mongo_map_bool.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": {"$map": {"input": [1, 2], "as": "x", "in": {"$eq": ["$$x", 1]}}}, "in": {"$toString": "$$this"}}}}}]);
db.mongo_map_bool.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": [1, 2], "as": "x", "in": {"$add": ["$$x", 1]}}}}}]);
db.mongo_map_bool.aggregate([{"$project": {"_id": 0, "a": {"$add": [{"$arrayElemAt": [{"$map": {"input": [1, 2], "as": "x", "in": {"$eq": ["$$x", 1]}}}, 0]}, 1]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

SET max_ast_elements = 1500;
db.mongo_cond_growth.aggregate([{"$project":{"_id":0,"v":{"$cond":[true,{"$arrayElemAt":[[{"$cond":[true,{"$arrayElemAt":[[{"$cond":[true,{"$arrayElemAt":[[{"$cond":[true,{"$arrayElemAt":[[{"$cond":[true,{"$arrayElemAt":[[{"$cond":[true,{"$arrayElemAt":[["$b"],0]},2]}],0]},2]}],0]},2]}],0]},2]}],0]},2]}],0]},2]}}}]);
SET dialect = 'clickhouse';
