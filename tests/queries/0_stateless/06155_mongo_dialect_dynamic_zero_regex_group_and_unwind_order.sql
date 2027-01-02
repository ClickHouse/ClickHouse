-- The Mongo dialect takes the negative zero held by a `Dynamic` for the number zero, tests the
-- elements of an array held by a `Dynamic` with `$regex`, groups equal numbers of different types
-- held by a `Dynamic` into one group, and keeps the order of the elements a `$unwind` made of one
-- document for `$first` and `$last`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_dynamic_zero (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_zero SELECT 1, CAST(toFloat64(-0.0), 'Dynamic');
INSERT INTO mongo_dynamic_zero SELECT 2, CAST(CAST(0, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_zero SELECT 3, CAST(CAST(1, 'Int64'), 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_zero.find({"v": 0}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_zero.find({"v": -0.0}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_zero.find({"v": {"$in": [0, 5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_zero.deleteMany({"v": {"$ne": 0}});
SET dialect = 'clickhouse';
SELECT 'zero', id FROM mongo_dynamic_zero ORDER BY id;

CREATE TABLE mongo_dynamic_regex (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_regex SELECT 1, CAST(['alpha'], 'Dynamic');
INSERT INTO mongo_dynamic_regex SELECT 2, CAST(['beta', 'apple'], 'Dynamic');
INSERT INTO mongo_dynamic_regex SELECT 3, CAST('avocado', 'Dynamic');
INSERT INTO mongo_dynamic_regex SELECT 4, CAST('beta', 'Dynamic');
INSERT INTO mongo_dynamic_regex SELECT 5, CAST([1, 2], 'Dynamic');

SET dialect = 'mongo';
db.mongo_dynamic_regex.find({"v": {"$regex": "^a"}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_regex.deleteMany({"v": {"$not": {"$regex": "^a"}}});
SET dialect = 'clickhouse';
SELECT 'regex', id FROM mongo_dynamic_regex ORDER BY id;

CREATE TABLE mongo_dynamic_group (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_group SELECT 1, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_group SELECT 2, CAST(CAST(7, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_group SELECT 3, CAST(toDecimal32('7.0', 1), 'Dynamic');
INSERT INTO mongo_dynamic_group SELECT 4, CAST(CAST(1.5, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_group SELECT 5, CAST('7', 'Dynamic');

SET allow_suspicious_types_in_group_by = 1;
SET allow_suspicious_types_in_order_by = 1;
SET dialect = 'mongo';
db.mongo_dynamic_group.aggregate([{"$group": {"_id": "$v", "n": {"$sum": 1}}}, {"$sort": {"n": -1, "_id": 1}}]);
db.mongo_dynamic_group.aggregate([{"$sortByCount": "$v"}]);
SET dialect = 'clickhouse';

CREATE TABLE mongo_unwind_order (id Int32, a Array(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_unwind_order VALUES (1, [3, 1, 2]), (2, [9, 8]);

SET dialect = 'mongo';
db.mongo_unwind_order.aggregate([{"$sort": {"id": 1}}, {"$unwind": "$a"}, {"$group": {"_id": null, "first": {"$first": "$a"}, "last": {"$last": "$a"}}}]);
db.mongo_unwind_order.aggregate([{"$sort": {"id": -1}}, {"$unwind": "$a"}, {"$group": {"_id": null, "first": {"$first": "$a"}, "last": {"$last": "$a"}}}]);
db.mongo_unwind_order.aggregate([{"$sort": {"id": 1}}, {"$unwind": "$a"}, {"$group": {"_id": "$id", "first": {"$first": "$a"}, "last": {"$last": "$a"}}}, {"$sort": {"_id": 1}}]);
