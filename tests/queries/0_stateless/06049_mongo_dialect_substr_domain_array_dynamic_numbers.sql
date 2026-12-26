-- Review fixes of the Mongo dialect: a negative start of `$substr` and `$substrBytes` gives an empty
-- string, a negative index or count of `$substrCP` is an error, and numbers are compared by value in
-- an `Array(Dynamic)` field, which a wire insert infers for an array that starts with a `null`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

SELECT '-- $substr, $substrBytes and $substrCP';
CREATE TABLE mongo_substr (id UInt8, s Int64, n Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_substr VALUES (1, -2, 2), (2, 1, -1);
SET dialect = 'mongo';
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substr": ["abcdef", -2, 1]}}}, {"$limit": 1}]);
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substrBytes": ["abcdef", -1, -1]}}}, {"$limit": 1}]);
db.mongo_substr.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "x": {"$substr": ["abcdef", "$s", 2]}}}]);
db.mongo_substr.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "x": {"$substrBytes": ["abcdef", 2, "$n"]}}}]);
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substr": ["abcdef", 2, -1]}}}, {"$limit": 1}]);
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", 2, 3]}}}, {"$limit": 1}]);
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", 2, -1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_substr.aggregate([{"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", -1, 1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_substr.aggregate([{"$match": {"id": 1}}, {"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", "$s", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_substr.aggregate([{"$match": {"id": 2}}, {"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", 0, "$n"]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_substr.aggregate([{"$match": {"id": 1}}, {"$project": {"_id": 0, "x": {"$substrCP": ["abcdef", 1, "$n"]}}}]);
SET dialect = 'clickhouse';

SELECT '-- numbers in an Array(Dynamic) field';
CREATE TABLE mongo_array_dynamic (id UInt8, a Array(Dynamic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_array_dynamic SELECT * FROM format(JSONEachRow, 'id UInt8, a Array(Dynamic)',
    '{"id":1,"a":[null,7]} {"id":2,"a":[null,2.5]} {"id":3,"a":[null,"7"]}');
SET dialect = 'mongo';
db.mongo_array_dynamic.find({"a": 7}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_dynamic.find({"a": 7.0}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_dynamic.find({"a": {"$in": [7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_dynamic.find({"a": {"$in": [1, 2.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_dynamic.find({"a": "7"}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_dynamic.updateMany({}, {"$addToSet": {"a": 7}});
db.mongo_array_dynamic.updateMany({"id": 1}, {"$push": {"a": 8}});
db.mongo_array_dynamic.deleteMany({"a": {"$ne": 7}});
SET dialect = 'clickhouse';
SELECT id, a, arrayMap(x -> dynamicType(x), a) FROM mongo_array_dynamic ORDER BY id;

DROP TABLE mongo_substr;
DROP TABLE mongo_array_dynamic;
