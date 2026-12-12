-- Review fixes of the Mongo dialect: the aggregation `$in` and the set operators compare numbers by
-- value in an `Array(Dynamic)` field, a sort on a `Dynamic` field orders numbers by value and the
-- types in the BSON order, `$push` and `$firstN` keep the order of the elements of a `$unwind`, and
-- `$substrCP` and `$substrBytes` of `null` are an empty string.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

SELECT '-- $in and the set operators on an Array(Dynamic) field';
CREATE TABLE mongo_sets (id UInt8, a Array(Dynamic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_sets SELECT * FROM format(JSONEachRow, 'id UInt8, a Array(Dynamic)',
    '{"id":1,"a":[null,7]} {"id":2,"a":[null,2.5]} {"id":3,"a":[null,"7"]}');
SET dialect = 'mongo';
db.mongo_sets.find({"$expr": {"$in": [7, "$a"]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_sets.find({"$expr": {"$in": [2.5, "$a"]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_sets.find({"$expr": {"$in": ["7", "$a"]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_sets.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1,
    "union": {"$setUnion": ["$a", [7]]},
    "difference": {"$setDifference": [[7], "$a"]},
    "equals": {"$setEquals": ["$a", [null, 7]]},
    "not_equals": {"$setEquals": ["$a", [7]]}}}]);
db.mongo_sets.deleteMany({"$expr": {"$not": [{"$in": [7, "$a"]}]}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_sets ORDER BY id;

SELECT '-- the same operators on ordinary arrays';
CREATE TABLE mongo_plain_sets (id UInt8, a Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_plain_sets VALUES (1, [3, 1, 2]), (2, [9, 8]);
SET dialect = 'mongo';
db.mongo_plain_sets.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1,
    "in": {"$in": [1, "$a"]},
    "union": {"$setUnion": ["$a", [1, 4]]},
    "difference": {"$setDifference": ["$a", [1]]},
    "equals": {"$setEquals": ["$a", [1, 2, 3, 3]]}}}]);
SET dialect = 'clickhouse';

SELECT '-- the order of $push and $firstN after $unwind';
SET dialect = 'mongo';
db.mongo_plain_sets.aggregate([{"$sort": {"id": 1}}, {"$unwind": "$a"},
    {"$group": {"_id": null, "xs": {"$push": "$a"}, "first": {"$firstN": {"input": "$a", "n": 2}}, "last": {"$lastN": {"input": "$a", "n": 2}}}}]);
db.mongo_plain_sets.aggregate([{"$sort": {"id": -1}}, {"$unwind": "$a"},
    {"$group": {"_id": null, "xs": {"$push": "$a"}, "first": {"$firstN": {"input": "$a", "n": 2}}}}]);
SET dialect = 'clickhouse';

SELECT '-- a sort on a Dynamic field';
CREATE TABLE mongo_sort_dynamic (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_sort_dynamic SELECT 1, CAST(CAST(1, 'Int64'), 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 2, CAST(CAST(100, 'Float64'), 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 3, CAST('abc', 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 4, CAST(NULL, 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 5, CAST(true, 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 6, CAST(CAST(2.5, 'Float64'), 'Dynamic');
INSERT INTO mongo_sort_dynamic SELECT 7, CAST('1', 'Dynamic');
SET dialect = 'mongo';
db.mongo_sort_dynamic.aggregate([{"$sort": {"v": 1}}, {"$group": {"_id": null, "ids": {"$push": "$id"}}}]);
db.mongo_sort_dynamic.aggregate([{"$sort": {"v": -1}}, {"$group": {"_id": null, "ids": {"$push": "$id"}}}]);
db.mongo_sort_dynamic.aggregate([{"$sort": {"v": 1}}, {"$limit": 2}, {"$project": {"_id": 0, "id": 1}}]);
SET dialect = 'clickhouse';

SELECT '-- $substrCP and $substrBytes of null';
SET dialect = 'mongo';
db.mongo_plain_sets.aggregate([{"$sort": {"id": 1}}, {"$limit": 1}, {"$project": {"_id": 0,
    "cp": {"$substrCP": [null, 0, 2]}, "bytes": {"$substrBytes": [null, 0, 2]}, "substr": {"$substr": [null, 0, 2]}}}]);
SET dialect = 'clickhouse';

DROP TABLE mongo_sets;
DROP TABLE mongo_plain_sets;
DROP TABLE mongo_sort_dynamic;
