-- The Mongo dialect keeps the booleans of nested arrays of mixed values inserted into an
-- `Array(Array(Dynamic))`, inserts a long array of integers within the default AST limit, compares
-- an `Array(Dynamic)` and an array held by a `Dynamic` with a literal array by the values of their
-- numbers, also in a negated filter of a delete and in group keys, and rejects a `$unionWith` of
-- collections whose named tuples name their elements differently.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_nested_mixed (id UInt8, a Array(Array(Dynamic))) ENGINE = MergeTree ORDER BY id;

SET dialect = 'mongo';
db.mongo_nested_mixed.insertOne({"id": 1, "a": [[true], [2]]});
db.mongo_nested_mixed.insertOne({"id": 2, "a": [[1, 2], [3]]});
SET dialect = 'clickhouse';
SELECT 'nested', id, a, arrayMap(y -> arrayMap(x -> dynamicType(x), y), a) FROM mongo_nested_mixed ORDER BY id;

CREATE TABLE mongo_long_array (a Array(Int64)) ENGINE = Memory;
CREATE TABLE mongo_long_dynamic_array (a Array(Dynamic)) ENGINE = Memory;

SET dialect = 'mongo';
db.mongo_long_array.insertOne({"a": [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,89,90,91,92,93,94,95,96,97,98,99,100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116,117,118,119,120,121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,138,139,140,141,142,143,144,145,146,147,148,149,150,151,152,153,154,155,156,157,158,159,160,161,162,163,164,165,166,167,168,169,170,171,172,173,174,175,176,177,178,179,180,181,182,183,184,185,186,187,188,189,190,191,192,193,194,195,196,197,198,199]});
db.mongo_long_dynamic_array.insertOne({"a": [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,83,84,85,86,87,88,89,90,91,92,93,94,95,96,97,98,99,100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115,116,117,118,119,120,121,122,123,124,125,126,127,128,129,130,131,132,133,134,135,136,137,138,139,140,141,142,143,144,145,146,147,148,149,150,151,152,153,154,155,156,157,158,159,160,161,162,163,164,165,166,167,168,169,170,171,172,173,174,175,176,177,178,179,180,181,182,183,184,185,186,187,188,189,190,191,192,193,194,195,196,197,198,199,true]});
SET dialect = 'clickhouse';
SELECT 'long', length(a), arraySum(a) FROM mongo_long_array;
SELECT 'long dynamic', length(a), arrayStringConcat(arrayDistinct(arrayMap(x -> dynamicType(x), a)), ',') FROM mongo_long_dynamic_array;

CREATE TABLE mongo_array_equality (id UInt8, a Array(Dynamic), d Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_array_equality SELECT * FROM format(JSONEachRow, 'id UInt8, a Array(Dynamic), d Dynamic',
    '{"id":1,"a":[null,7],"d":[7,null]}\n{"id":2,"a":[null,7.0],"d":[7.0,null]}\n{"id":3,"a":[1,2],"d":5}');

SET dialect = 'mongo';
db.mongo_array_equality.find({"$expr": {"$eq": ["$a", [null, 7]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_equality.find({"$expr": {"$eq": ["$d", [7, null]]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_equality.find({"$expr": {"$eq": ["$d", 5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_equality.find({"$expr": {"$eq": ["$a", 7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_array_equality.aggregate([{"$group": {"_id": null, "s": {"$addToSet": "$a"}}}, {"$project": {"_id": 0, "n": {"$size": "$s"}}}]);
db.mongo_array_equality.deleteMany({"$expr": {"$ne": ["$a", [null, 7]]}});
SET dialect = 'clickhouse';
SELECT 'equality', id FROM mongo_array_equality ORDER BY id;

CREATE TABLE mongo_tuple_x (v Tuple(x Int32)) ENGINE = Memory;
CREATE TABLE mongo_tuple_y (v Tuple(y Int32)) ENGINE = Memory;
CREATE TABLE mongo_tuple_wide_x (v Tuple(x Int64)) ENGINE = Memory;
INSERT INTO mongo_tuple_x VALUES ((1));
INSERT INTO mongo_tuple_y VALUES ((2));
INSERT INTO mongo_tuple_wide_x VALUES ((3));

SET dialect = 'mongo';
db.mongo_tuple_x.aggregate([{"$unionWith": "mongo_tuple_y"}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_tuple_x.aggregate([{"$unionWith": "mongo_tuple_wide_x"}, {"$sort": {"v.x": 1}}]);
SET dialect = 'clickhouse';
