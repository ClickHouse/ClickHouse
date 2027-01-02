-- The Mongo dialect rejects an operator that answers a boolean, such as `$eq`, as an operand of
-- arithmetic, keeps the booleans of such an operator in an array expression next to numbers, and
-- compares the numbers of arrays nested in a `Dynamic` by value at any depth.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_boolean_operators (id UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_boolean_operators VALUES (1);

SET dialect = 'mongo';
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$eq": [1, 1]}, 1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "x": {"$abs": {"$and": [true]}}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_boolean_operators.deleteMany({"$expr": {"$eq": [{"$add": [{"$eq": [1, 1]}, 1]}, 2]}}); -- { clientError BAD_ARGUMENTS }
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "a": [{"$eq": [1, 1]}, 2]}}]);
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": [{"$eq": [1, 1]}, 2], "in": {"$toString": "$$this"}}}}}]);
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "a": [{"$eq": [1, 1]}, {"$ne": [1, 1]}]}}]);
db.mongo_boolean_operators.aggregate([{"$project": {"_id": 0, "a": [{"$eq": [1, 1]}, "$id"]}}]);
SET dialect = 'clickhouse';
SELECT 'kept', count() FROM mongo_boolean_operators;

CREATE TABLE mongo_nested_dynamic (id UInt8, a Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_nested_dynamic SELECT * FROM format(JSONEachRow, 'id UInt8, a Dynamic',
    '{"id":1,"a":[[null,7]]}\n{"id":2,"a":[[null,8]]}\n{"id":3,"a":[[[7.0]]]}\n{"id":4,"a":5}');

SET dialect = 'mongo';
db.mongo_nested_dynamic.find({"$expr": {"$eq": ["$a", [[null, 7]]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_nested_dynamic.find({"$expr": {"$eq": ["$a", [[[7]]]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_nested_dynamic.find({"$expr": {"$ne": ["$a", [[null, 7]]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_nested_dynamic.deleteMany({"$expr": {"$ne": ["$a", [[null, 7]]]}});
SET dialect = 'clickhouse';
SELECT 'nested', id FROM mongo_nested_dynamic ORDER BY id;

DROP TABLE mongo_boolean_operators;
DROP TABLE mongo_nested_dynamic;
