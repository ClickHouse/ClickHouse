-- Review fixes of the Mongo dialect: number equality on `Dynamic`, `Dynamic(max_types=N)` sort keys,
-- `$unionWith` of nested booleans, `$rename` of a boolean, `$currentDate` on a number and `$substr`
-- with a negative length.

SET enable_mongo_dialect = 1;
SET allow_suspicious_types_in_order_by = 1;
SET mutations_sync = 2;

SELECT '-- a number is found in a Dynamic, whatever type of number it holds';
CREATE TABLE mongo_dyn_numbers (id UInt8, v Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dyn_numbers SELECT * FROM format(JSONEachRow, 'id UInt8, v Dynamic',
    '{"id":1,"v":null} {"id":2,"v":7} {"id":3,"v":7.0} {"id":4,"v":"7"} {"id":5,"v":true} {"id":6,"v":8} {"id":7,"v":7.5}');
SET dialect = 'mongo';
db.mongo_dyn_numbers.find({"v": 7}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.find({"v": {"$eq": 7.0}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.find({"v": 7.5}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.find({"v": {"$in": [7, 9]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.find({"v": {"$in": [7.5, 8]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.find({"v": {"$nin": [7, 9]}}, {"_id": 0, "id": 1}).sort({"id": 1});
db.mongo_dyn_numbers.deleteMany({"v": {"$ne": 7}});
SET dialect = 'clickhouse';
SELECT id, v, dynamicType(v) FROM mongo_dyn_numbers ORDER BY id;

SELECT '-- a number is still found in typed columns';
CREATE TABLE mongo_typed_numbers (id UInt8, d Decimal(38, 1), u UInt64, f Float32, i Int128) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_typed_numbers VALUES (1, 7, 7, 7, 7), (2, 8, 8, 8, 8);
SET dialect = 'mongo';
db.mongo_typed_numbers.find({"d": 7, "u": 7, "f": 7, "i": 7}, {"_id": 0, "id": 1});
db.mongo_typed_numbers.find({"d": {"$in": [7, 9]}, "u": {"$in": [7, 9]}, "f": {"$in": [7, 9]}, "i": {"$in": [7, 9]}}, {"_id": 0, "id": 1});
SET dialect = 'clickhouse';

SELECT '-- a sort on an array held by a Dynamic with max_types is rejected';
CREATE TABLE mongo_dyn_sort (id Int32, a Dynamic(max_types=1)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_dyn_sort VALUES (1, [9, 1]), (2, [2, 3]);
SET dialect = 'mongo';
db.mongo_dyn_sort.find({}, {"id": 1}).sort({"a": 1}); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_dyn_sort.aggregate([{"$sort": {"a": -1}}, {"$limit": 1}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SET dialect = 'clickhouse';

SELECT '-- $unionWith rejects a nested boolean that would become a number';
CREATE TABLE mongo_union_a (v Tuple(flag Bool, other Bool)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_b (v Tuple(flag Int32, other Dynamic)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_c (v Tuple(flag Bool, other Bool)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_bool (v Bool) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE mongo_union_dynamic (v Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_union_a VALUES ((true, true));
INSERT INTO mongo_union_b VALUES ((1, NULL));
INSERT INTO mongo_union_c VALUES ((false, true));
INSERT INTO mongo_union_bool VALUES (true);
INSERT INTO mongo_union_dynamic VALUES (1);
SET dialect = 'mongo';
db.mongo_union_a.aggregate([{"$unionWith": "mongo_union_b"}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_b.aggregate([{"$unionWith": "mongo_union_a"}, {"$count": "n"}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_union_a.aggregate([{"$unionWith": "mongo_union_c"}, {"$sort": {"v.flag": 1}}]);
db.mongo_union_bool.aggregate([{"$unionWith": "mongo_union_dynamic"}, {"$count": "n"}]);
SET dialect = 'clickhouse';

SELECT '-- $rename does not turn a boolean into a number';
CREATE TABLE mongo_rename_bool (a Bool, b Int32, c Bool, d Dynamic, e Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_rename_bool VALUES (true, 7, false, 1, 9);
SET dialect = 'mongo';
db.mongo_rename_bool.updateMany({}, {"$rename": {"a": "b"}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SET dialect = 'clickhouse';
SELECT a, b FROM mongo_rename_bool;
SET dialect = 'mongo';
db.mongo_rename_bool.updateMany({}, {"$rename": {"a": "c"}});
db.mongo_rename_bool.updateMany({}, {"$rename": {"b": "e"}});
SET dialect = 'clickhouse';
SELECT a, b, c, d, e FROM mongo_rename_bool;

SELECT '-- $currentDate rejects a column that is not a date';
CREATE TABLE mongo_current_date (x Int32, s String, y DateTime64(3), z Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_current_date VALUES (0, '', 0, 0);
SET dialect = 'mongo';
db.mongo_current_date.updateMany({}, {"$currentDate": {"x": true}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_current_date.updateMany({}, {"$currentDate": {"s": {"$type": "date"}}}); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
db.mongo_current_date.updateMany({}, {"$currentDate": {"y": true, "z": true}});
SET dialect = 'clickhouse';
SELECT x, s, y > now() - INTERVAL 1 DAY, dynamicType(z) FROM mongo_current_date;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done;

SELECT '-- $substr with a negative length takes the rest of the string';
CREATE TABLE mongo_substr (id UInt8, s String, n Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_substr VALUES (1, 'abcdef', -1), (2, 'abcdef', 2);
SET dialect = 'mongo';
db.mongo_substr.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "literal": {"$substr": ["abcdef", 2, -1]}, "bytes": {"$substrBytes": ["$s", 1, -5]}, "field": {"$substr": ["$s", 1, "$n"]}, "positive": {"$substr": ["$s", 1, 2]}, "expression": {"$substr": ["$s", 1, {"$add": ["$n", 3]}]}}}]);
SET dialect = 'clickhouse';
