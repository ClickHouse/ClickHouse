-- The Mongo dialect keeps the booleans of an array expression of an aggregation next to its numbers,
-- rejects a `$rename` that would turn a document into an array by losing the names of its fields,
-- and rejects a `$unionWith` of pipelines whose fields hold documents with different field names.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_array_booleans (id UInt8, b Bool, n Int32, d Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_array_booleans VALUES (1, true, 5, 3);

SET dialect = 'mongo';
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": [true, 2]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": [true, 2], "in": {"$toString": "$$this"}}}}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": [[true], [2]]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": ["$b", 2]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": ["$b", "$n"]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": ["$d", true]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": {"$map": {"input": [1, 2], "in": ["$$this", true]}}}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": ["$n", 2]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": ["$b", true]}}]);
db.mongo_array_booleans.aggregate([{"$project": {"_id": 0, "a": [1, 2.5]}}]);
db.mongo_array_booleans.deleteMany({"$expr": {"$ne": [["$b", 2], [true, 2]]}});
SET dialect = 'clickhouse';
SELECT 'kept', count() FROM mongo_array_booleans;

CREATE TABLE mongo_rename_tuple (id UInt8, source Tuple(x Int32), target Tuple(Int64), other Tuple(x Int32), d Dynamic)
    ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_rename_tuple VALUES (1, (1), (2), (3), 4);

SET dialect = 'mongo';
db.mongo_rename_tuple.updateMany({}, {"$rename": {"source": "target"}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_rename_tuple.updateMany({}, {"$rename": {"other": "d"}});
SET dialect = 'clickhouse';
SELECT 'rename', source, target, other, d, dynamicType(d) FROM mongo_rename_tuple;

CREATE TABLE mongo_union_x (v Tuple(x Int32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_y (v Tuple(y Int32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_wide_x (v Tuple(x Int64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_union_x VALUES ((1));
INSERT INTO mongo_union_y VALUES ((2));
INSERT INTO mongo_union_wide_x VALUES ((3));

SET dialect = 'mongo';
db.mongo_union_x.aggregate([{"$project": {"u": "$v"}}, {"$unionWith": {"coll": "mongo_union_y", "pipeline": [{"$project": {"u": "$v"}}]}}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_x.aggregate([{"$project": {"_id": 0, "u": "$v"}}, {"$unionWith": {"coll": "mongo_union_wide_x", "pipeline": [{"$project": {"_id": 0, "u": "$v"}}]}}, {"$sort": {"u.x": 1}}]);
SET dialect = 'clickhouse';
