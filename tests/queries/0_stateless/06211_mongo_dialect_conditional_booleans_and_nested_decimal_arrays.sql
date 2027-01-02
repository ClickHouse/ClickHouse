-- The Mongo dialect keeps the chosen result of `$cond` and `$switch` when another result is a
-- boolean, rejects a boolean that such a conditional answers as an operand of arithmetic, keeps it
-- as a boolean in an array expression, and does not take different decimals nested in arrays of a
-- `Dynamic` for equal ones.

SET enable_mongo_dialect = 1;

CREATE TABLE mongo_conditional_booleans (id UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_conditional_booleans VALUES (1);

SET dialect = 'mongo';
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "c": {"$cond": [false, true, 2]}, "s": {"$switch": {"branches": [{"case": false, "then": true}], "default": 2}}}}]);
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "c": {"$cond": {"if": true, "then": true, "else": 2}}, "s": {"$switch": {"branches": [{"case": true, "then": {"$eq": [1, 1]}}, {"case": true, "then": 2.5}]}}}}]);
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "c": {"$cond": [true, {"$eq": ["$id", 1]}, false]}}}]);
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "a": [{"$cond": [true, true, false]}, 2]}}]);
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "a": [{"$cond": [true, {"$eq": [1, 1]}, false]}, {"$switch": {"branches": [{"case": true, "then": false}], "default": true}}]}}]);
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [true, true, false]}, 1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "x": {"$multiply": [{"$switch": {"branches": [{"case": true, "then": {"$eq": [1, 1]}}], "default": false}}, 1]}}}]); -- { clientError BAD_ARGUMENTS }
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [true, true, 2]}, 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_conditional_booleans.aggregate([{"$project": {"_id": 0, "x": {"$add": [{"$cond": [false, true, 2]}, 1]}}}]);
SET dialect = 'clickhouse';

CREATE TABLE mongo_nested_decimals (id UInt8, a Dynamic, b Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO mongo_nested_decimals SELECT 1,
    CAST([[toDecimal128('0.123456789012345678901', 21)]], 'Dynamic'), CAST([[toDecimal128('0.123456789012345678902', 21)]], 'Dynamic');
INSERT INTO mongo_nested_decimals SELECT 2,
    CAST([[toDecimal128('0.123456789012345678901', 21)]], 'Dynamic'), CAST([[toDecimal128('0.123456789012345678901', 21)]], 'Dynamic');
INSERT INTO mongo_nested_decimals SELECT 3, CAST([[toDecimal128('0.12', 21)]], 'Dynamic'), CAST([[0.12]], 'Dynamic');
INSERT INTO mongo_nested_decimals SELECT 4, CAST([[toDecimal128('7', 21)]], 'Dynamic'), CAST([[CAST(7, 'Int64')]], 'Dynamic');

SET dialect = 'mongo';
db.mongo_nested_decimals.aggregate([{"$sort": {"id": 1}}, {"$project": {"_id": 0, "id": 1, "same": {"$eq": ["$a", "$b"]}}}]);
SET dialect = 'clickhouse';

DROP TABLE mongo_conditional_booleans;
DROP TABLE mongo_nested_decimals;
