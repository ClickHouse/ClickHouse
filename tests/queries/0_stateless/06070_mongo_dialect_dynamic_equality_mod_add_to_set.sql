-- Review fixes of the Mongo dialect: `$eq` and `$ne` of `$expr`, the `$mod` filter and the
-- `$addToSet` accumulator compare numbers by value in a `Dynamic` field, which a wire insert infers
-- for a field whose first value is `null`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

SELECT '-- $eq and $ne of $expr';
CREATE TABLE mongo_dynamic_eq (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_eq SELECT 1, CAST(NULL, 'Dynamic');
INSERT INTO mongo_dynamic_eq SELECT 2, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_eq SELECT 3, CAST(CAST(7, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_eq SELECT 4, CAST('7', 'Dynamic');
INSERT INTO mongo_dynamic_eq SELECT 5, CAST(CAST(8, 'Int64'), 'Dynamic');
SET dialect = 'mongo';
db.mongo_dynamic_eq.find({"$expr": {"$eq": ["$v", 7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_eq.find({"$expr": {"$eq": [7.0, "$v"]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_eq.find({"$expr": {"$eq": ["$v", null]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_eq.find({"$expr": {"$ne": ["$v", 7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_eq.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1, "eq": {"$eq": ["$v", 7]}, "ne": {"$ne": ["$v", 7]}}}]);
db.mongo_dynamic_eq.deleteMany({"$expr": {"$ne": ["$v", 7]}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_dynamic_eq ORDER BY id;

SELECT '-- $eq and $ne of ordinary columns';
CREATE TABLE mongo_plain_eq (id UInt8, x Int32, s String) ENGINE = Memory;
INSERT INTO mongo_plain_eq VALUES (1, 7, 'a'), (2, 8, 'b');
SET dialect = 'mongo';
db.mongo_plain_eq.find({"$expr": {"$eq": ["$x", 7]}}, {"_id": 0, "id": 1});
db.mongo_plain_eq.find({"$expr": {"$ne": ["$s", "a"]}}, {"_id": 0, "id": 1});
SET dialect = 'clickhouse';

SELECT '-- $mod';
CREATE TABLE mongo_dynamic_mod (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dynamic_mod SELECT 1, CAST(NULL, 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 2, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 3, CAST(CAST(-7.9, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 4, CAST('7', 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 5, CAST(true, 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 6, CAST(CAST(8, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_mod SELECT 7, CAST(toDecimal64(9.5, 2), 'Dynamic');
SET dialect = 'mongo';
db.mongo_dynamic_mod.find({"v": {"$mod": [2, 1]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_mod.find({"v": {"$mod": [2, -1]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dynamic_mod.deleteMany({"v": {"$not": {"$mod": [2, 1]}}});
SET dialect = 'clickhouse';
SELECT id FROM mongo_dynamic_mod ORDER BY id;

SELECT '-- $addToSet';
CREATE TABLE mongo_dynamic_set (g UInt8, v Dynamic) ENGINE = Memory;
INSERT INTO mongo_dynamic_set SELECT 1, CAST(CAST(7, 'Int64'), 'Dynamic');
INSERT INTO mongo_dynamic_set SELECT 1, CAST(CAST(7, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_set SELECT 1, CAST('7', 'Dynamic');
INSERT INTO mongo_dynamic_set SELECT 1, CAST(NULL, 'Dynamic');
INSERT INTO mongo_dynamic_set SELECT 2, CAST(CAST(2.5, 'Float64'), 'Dynamic');
INSERT INTO mongo_dynamic_set SELECT 2, CAST(CAST(2.5, 'Float32'), 'Dynamic');
SET dialect = 'mongo';
db.mongo_dynamic_set.aggregate([{"$group": {"_id": "$g", "s": {"$addToSet": "$v"}}}, {"$project": {"_id": 1, "n": {"$size": "$s"}}}, {"$sort": {"_id": 1}}]);
SET dialect = 'clickhouse';

CREATE TABLE mongo_plain_set (g UInt8, x Int32, a Array(Int32)) ENGINE = Memory;
INSERT INTO mongo_plain_set VALUES (1, 3, [1]), (1, 3, [1]), (1, 4, [2]);
SET dialect = 'mongo';
db.mongo_plain_set.aggregate([{"$group": {"_id": "$g", "s": {"$addToSet": "$x"}, "a": {"$addToSet": "$a"}}}, {"$project": {"_id": 0, "n": {"$size": "$s"}, "m": {"$size": "$a"}}}]);
SET dialect = 'clickhouse';
