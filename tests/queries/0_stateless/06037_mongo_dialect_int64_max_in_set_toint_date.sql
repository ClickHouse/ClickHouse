-- Review and CI fixes of the Mongo dialect: equality with the largest `Int64` (the conversion of
-- that constant to `Float64` and back was undefined behavior), `$in` lists converted as a whole for a
-- `Dynamic` field, a subdocument assigned by `$set`, and `$toInt` of a date. A dotted name inside an
-- assigned subdocument is rejected on the client, so that is in `06038_mongo_dialect_set_dotted_name`.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

SELECT '-- the largest Int64 is found, and only itself';
CREATE TABLE mongo_int64_max (id UInt8, v Int64, d Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_int64_max SELECT * FROM format(JSONEachRow, 'id UInt8, v Int64, d Dynamic',
    '{"id":1,"v":9223372036854775807,"d":9223372036854775807} {"id":2,"v":-9223372036854775808,"d":-9223372036854775808} {"id":3,"v":7,"d":7} {"id":4,"v":-1,"d":2.5}');
SET dialect = 'mongo';
db.mongo_int64_max.find({"v": 9223372036854775807}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"v": {"$eq": -9223372036854775808}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"v": {"$ne": 9223372036854775807}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"d": 9223372036854775807}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"d": -9223372036854775808}, {"_id": 0, "id": 1}).sort({"id": 1});
SET dialect = 'clickhouse';

SELECT '-- $in mixes signed, unsigned and floating point numbers';
SET dialect = 'mongo';
db.mongo_int64_max.find({"v": {"$in": [9223372036854775807, -1, 300]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"d": {"$in": [9223372036854775807, -5, 2.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"v": {"$in": [-1]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"d": {"$in": [7]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_int64_max.find({"d": {"$nin": [7, 2.5]}}, {"_id": 0, "id": 1}).sort({"id": 1});
SET dialect = 'clickhouse';

SELECT '-- a subdocument assigned by $set writes the columns of its nested fields';
CREATE TABLE mongo_dotted_set (id Int32, `a.b.c` Int32, `a.b` Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dotted_set VALUES (1, 0, 0);
SET dialect = 'mongo';
db.mongo_dotted_set.updateMany({}, {"$set": {"a": {"b": {"c": 3}}}});
SET dialect = 'clickhouse';
SELECT id, `a.b.c`, `a.b` FROM mongo_dotted_set;

SELECT '-- $toInt of a date is an error';
CREATE TABLE mongo_toint_date (id Int32, ts DateTime64(3, 'UTC'), d Dynamic, n Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_toint_date VALUES (1, 1500, 5, 7);
SET dialect = 'mongo';
db.mongo_toint_date.aggregate([{"$project": {"_id": 0, "v": {"$toInt": {"$date": 1500}}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_toint_date.aggregate([{"$project": {"_id": 0, "v": {"$toInt": "$ts"}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_toint_date.aggregate([{"$project": {"_id": 0, "v": {"$toInt": "$d"}, "w": {"$toInt": "$n"}, "l": {"$toLong": "$ts"}}}]);
SET dialect = 'clickhouse';
