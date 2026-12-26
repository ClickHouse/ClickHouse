-- The Mongo dialect keeps a boolean apart from a number among the results of nested `$cond`,
-- `$switch` and `$ifNull`, and from `$arrayElemAt` or `$first` of an array of booleans, rejects
-- such a boolean in arithmetic, and does not take a date in a nested array held by a `Dynamic` for
-- a string of the same text.

SET enable_mongo_dialect = 1;

CREATE TABLE mongo_nested_booleans (id UInt8, a Array(Bool), b Bool, i Int32, ai Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_nested_booleans VALUES (1, [true], true, 5, [7]);

SET dialect = 'mongo';
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "f": {"$cond": [false, {"$cond": [true, "$b", "$b"]}, 2]}, "t": {"$cond": [true, {"$cond": [true, "$b", "$b"]}, 2]}}}]);
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "f": {"$cond": [false, {"$arrayElemAt": ["$a", 0]}, 2]}, "t": {"$cond": [true, {"$arrayElemAt": ["$a", 0]}, 2]}, "n": {"$cond": [true, {"$arrayElemAt": ["$ai", 0]}, 2]}}}]);
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "f": {"$cond": [false, {"$cond": [true, "$i", {"$eq": [1, 1]}]}, 2]}, "s": {"$switch": {"branches": [{"case": true, "then": {"$cond": [true, "$b", 1]}}], "default": {"$ifNull": [null, "$i"]}}}}}]);
db.mongo_nested_booleans.aggregate([{"$group": {"_id": {"$ifNull": [{"$first": "$ai"}, "$i"]}, "n": {"$sum": 1}}}]);
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$arrayElemAt": ["$ai", 0]}, 1]}, "y": {"$add": [{"$cond": [true, "$i", {"$arrayElemAt": ["$ai", 0]}]}, 1]}}}]);
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$arrayElemAt": ["$a", 0]}, 1]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_nested_booleans.aggregate([{"$project": {"_id": 0, "x": {"$multiply": [{"$first": "$a"}, 1]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SET dialect = 'clickhouse';

CREATE TABLE mongo_nested_dates (id UInt8, a Dynamic, b Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_nested_dates SELECT 1,
    CAST([[toDateTime64('2020-01-02 03:04:05.000', 3, 'UTC')]], 'Dynamic'),
    CAST([['2020-01-02 03:04:05.000']], 'Dynamic');
INSERT INTO mongo_nested_dates SELECT 2,
    CAST([[CAST(toDateTime64('2020-01-02 03:04:05.000', 3, 'UTC'), 'Dynamic')]], 'Dynamic'),
    CAST([[CAST('2020-01-02 03:04:05.000', 'Dynamic')]], 'Dynamic');
INSERT INTO mongo_nested_dates SELECT 3,
    CAST([[toDateTime64('2020-01-02 03:04:05.000', 3, 'UTC')]], 'Dynamic'),
    CAST([[toDateTime64('2020-01-02 03:04:05.000', 3, 'UTC')]], 'Dynamic');
INSERT INTO mongo_nested_dates SELECT 4, CAST([[CAST(CAST(7, 'Int64'), 'Dynamic')]], 'Dynamic'), CAST([[7]], 'Dynamic');

SET dialect = 'mongo';
db.mongo_nested_dates.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1, "same": {"$eq": ["$a", "$b"]}}}]);
SET dialect = 'clickhouse';

DROP TABLE mongo_nested_booleans;
DROP TABLE mongo_nested_dates;
