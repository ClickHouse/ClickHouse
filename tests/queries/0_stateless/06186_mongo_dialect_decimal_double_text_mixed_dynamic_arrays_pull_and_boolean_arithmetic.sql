-- The Mongo dialect finds a decimal held by a `Dynamic` equal to the double of the same value whose
-- text differs, keeps a boolean in an array of mixed values inserted into an `Array(Dynamic)`,
-- removes with `$pull` an integer an `Array(Dynamic)` holds as an `Int64`, and rejects a boolean
-- operand of an arithmetic operator.

SET enable_mongo_dialect = 1;
SET mutations_sync = 2;

CREATE TABLE mongo_decimal_double (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_decimal_double SELECT 1, CAST(toDecimal128('0.00000095367431640625', 20), 'Dynamic');
INSERT INTO mongo_decimal_double SELECT 2, CAST(toFloat64(9.5367431640625e-7), 'Dynamic');
INSERT INTO mongo_decimal_double SELECT 3, CAST(toDecimal128('0.1', 5), 'Dynamic');
INSERT INTO mongo_decimal_double SELECT 4, CAST(toDecimal256('1e-50', 50), 'Dynamic');

SET dialect = 'mongo';
db.mongo_decimal_double.find({"v": 9.5367431640625e-7}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_decimal_double.find({"v": {"$numberDecimal": "0.00000095367431640625"}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_decimal_double.find({"v": {"$in": [0.1, 1e-50]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_decimal_double.deleteMany({"v": {"$ne": 9.5367431640625e-7}});
SET dialect = 'clickhouse';
SELECT 'decimal', id FROM mongo_decimal_double ORDER BY id;

CREATE TABLE mongo_mixed_array (id UInt8, a Array(Dynamic)) ENGINE = MergeTree ORDER BY id;

SET dialect = 'mongo';
db.mongo_mixed_array.insertOne({"id": 1, "a": [true, 2]});
db.mongo_mixed_array.insertOne({"id": 2, "a": [null]});
db.mongo_mixed_array.updateMany({"id": 2}, {"$push": {"a": {"$each": [true, 2, "s"]}}});
SET dialect = 'clickhouse';
SELECT 'mixed', id, a, arrayMap(x -> dynamicType(x), a) FROM mongo_mixed_array ORDER BY id;

CREATE TABLE mongo_pull_dynamic (id UInt8, a Array(Dynamic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_pull_dynamic SELECT 1, [CAST(CAST(7, 'Int64'), 'Dynamic'), CAST(CAST(8, 'Int64'), 'Dynamic'), CAST(9.5, 'Dynamic'), CAST(true, 'Dynamic')];

SET dialect = 'mongo';
db.mongo_pull_dynamic.updateMany({}, {"$pull": {"a": 7}});
db.mongo_pull_dynamic.updateMany({}, {"$pullAll": {"a": [8.0, {"$numberDecimal": "9.50"}, 1]}});
SET dialect = 'clickhouse';
SELECT 'pull', id, a FROM mongo_pull_dynamic ORDER BY id;

CREATE TABLE mongo_boolean_arithmetic (id UInt8, b Bool, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_boolean_arithmetic VALUES (1, true, true), (2, false, 5);

SET dialect = 'mongo';
db.mongo_boolean_arithmetic.aggregate([{"$project": {"x": {"$add": ["$b", 1]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_arithmetic.aggregate([{"$project": {"x": {"$multiply": ["$b", 2]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_arithmetic.aggregate([{"$project": {"x": {"$divide": ["$b", 2]}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_arithmetic.aggregate([{"$project": {"x": {"$abs": "$b"}}}]); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_arithmetic.aggregate([{"$project": {"x": {"$subtract": ["$v", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_boolean_arithmetic.deleteMany({"$expr": {"$eq": [{"$add": ["$b", 1]}, 2]}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_boolean_arithmetic.aggregate([{"$match": {"id": 2}}, {"$project": {"_id": 0, "x": {"$add": ["$v", 1]}}}]);
SET dialect = 'clickhouse';
SELECT 'boolean', count() FROM mongo_boolean_arithmetic;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'mongo_boolean_arithmetic';
