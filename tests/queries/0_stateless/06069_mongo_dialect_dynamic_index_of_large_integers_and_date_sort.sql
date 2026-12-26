-- Review fixes of the Mongo dialect: `$indexOfArray` and `$setIntersection` compare numbers by value
-- in an `Array(Dynamic)` field, the set operators keep a `UInt64` that neither `Int64` nor `Float64`
-- holds exactly, and a sort on a `Dynamic` field orders large integers and dates of different types
-- by value.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

SELECT '-- $indexOfArray and $setIntersection on an Array(Dynamic) field';
CREATE TABLE mongo_index_of (id UInt8, a Array(Dynamic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_index_of SELECT * FROM format(JSONEachRow, 'id UInt8, a Array(Dynamic)', '{"id":1,"a":[null,7]} {"id":2,"a":[null,"7"]}');
SET dialect = 'mongo';
db.mongo_index_of.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1,
    "i": {"$indexOfArray": ["$a", 7]},
    "s": {"$indexOfArray": ["$a", "7"]},
    "intersection": {"$setIntersection": ["$a", [7, 8]]}}}]);
db.mongo_index_of.deleteMany({"$expr": {"$eq": [{"$indexOfArray": ["$a", 7]}, -1]}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_index_of ORDER BY id;

SELECT '-- the same operators on ordinary arrays';
CREATE TABLE mongo_plain_index_of (id UInt8, a Array(Int32), b Array(Int32)) ENGINE = Memory;
INSERT INTO mongo_plain_index_of VALUES (1, [3, 1, 2, 1], [1, 2, 5]);
SET dialect = 'mongo';
db.mongo_plain_index_of.aggregate([{"$project": {"_id": 0,
    "i": {"$indexOfArray": ["$a", 1]},
    "missing": {"$indexOfArray": ["$a", 9]},
    "intersection": {"$setIntersection": ["$a", "$b"]},
    "three": {"$setIntersection": ["$a", "$b", [2]]},
    "one": {"$setIntersection": ["$a"]}}}]);
SET dialect = 'clickhouse';

SELECT '-- large UInt64 elements of an Array(Dynamic) field';
CREATE TABLE mongo_large (a Array(Dynamic)) ENGINE = Memory;
INSERT INTO mongo_large SELECT [CAST(9223372036854775809, 'Dynamic'), CAST(9223372036854775810, 'Dynamic')];
SET dialect = 'mongo';
db.mongo_large.aggregate([{"$project": {"_id": 0,
    "u": {"$setUnion": ["$a", []]},
    "d": {"$setDifference": ["$a", []]},
    "e": {"$setEquals": ["$a", [9223372036854775809]]},
    "same": {"$setEquals": ["$a", [9223372036854775810, 9223372036854775809]]}}}]);
SET dialect = 'clickhouse';

SELECT '-- a sort on large Int64 values in a Dynamic field';
CREATE TABLE mongo_sort_large (id Int32, v Dynamic) ENGINE = Memory;
INSERT INTO mongo_sort_large SELECT 1, CAST(CAST(1, 'Int64'), 'Dynamic');
INSERT INTO mongo_sort_large SELECT 2, CAST(CAST(9007199254740993, 'Int64'), 'Dynamic');
INSERT INTO mongo_sort_large SELECT 3, CAST(CAST(2, 'Int64'), 'Dynamic');
INSERT INTO mongo_sort_large SELECT 4, CAST(CAST(9007199254740992, 'Int64'), 'Dynamic');
SET dialect = 'mongo';
db.mongo_sort_large.aggregate([{"$sort": {"v": 1}}, {"$project": {"_id": 0, "id": 1}}]);
db.mongo_sort_large.aggregate([{"$sort": {"v": -1}}, {"$limit": 1}, {"$project": {"_id": 0, "id": 1}}]);
SET dialect = 'clickhouse';

SELECT '-- a sort on dates of different types in a Dynamic field';
CREATE TABLE mongo_sort_dates (id Int32, d Dynamic) ENGINE = Memory;
INSERT INTO mongo_sort_dates SELECT 1, CAST(toDateTime('2025-01-01 00:00:00', 'UTC'), 'Dynamic');
INSERT INTO mongo_sort_dates SELECT 2, CAST(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), 'Dynamic');
INSERT INTO mongo_sort_dates SELECT 3, CAST(toDateTime64('2022-06-01 00:00:00.5', 3, 'UTC'), 'Dynamic');
INSERT INTO mongo_sort_dates SELECT 4, CAST(toDateTime('2021-01-01 00:00:00', 'UTC'), 'Dynamic');
SET dialect = 'mongo';
db.mongo_sort_dates.aggregate([{"$sort": {"d": 1}}, {"$project": {"_id": 0, "id": 1}}]);
db.mongo_sort_dates.aggregate([{"$sort": {"d": -1}}, {"$limit": 1}, {"$project": {"_id": 0, "id": 1}}]);
SET dialect = 'clickhouse';

DROP TABLE mongo_index_of;
DROP TABLE mongo_plain_index_of;
DROP TABLE mongo_large;
DROP TABLE mongo_sort_large;
DROP TABLE mongo_sort_dates;
