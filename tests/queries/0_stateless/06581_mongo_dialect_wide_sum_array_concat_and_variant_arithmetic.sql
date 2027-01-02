-- The Mongo dialect rejects a `$sum` that does not fit its type: ClickHouse accumulates an `Int128` and a
-- `Decimal256` in their own types, which wrap around, so the sum of positive values would be negative.
-- A sum that fits is kept. `$concatArrays` and `$setUnion` keep a boolean next to a number instead of
-- converting the number to a boolean, so a `deleteMany` on the size of such a union keeps the document.
-- A date or a boolean held by a `Variant` is rejected in `$add` and `$subtract`, as the ones held by a
-- `Dynamic` are, and a `deleteMany` comparing such a sum keeps the document.
-- The Mongo queries are not interleaved with comments, which the dialect does not parse.

DROP TABLE IF EXISTS mongo_wide_sum;
DROP TABLE IF EXISTS mongo_wide_sum_fits;
DROP TABLE IF EXISTS mongo_decimal256_sum;
DROP TABLE IF EXISTS mongo_array_categories;
DROP TABLE IF EXISTS mongo_variant_date;
DROP TABLE IF EXISTS mongo_variant_bool;
DROP TABLE IF EXISTS mongo_variant_number;

CREATE TABLE mongo_wide_sum (v Int128) ENGINE = Memory;
INSERT INTO mongo_wide_sum VALUES (170141183460469231731687303715884105727), (1);
CREATE TABLE mongo_wide_sum_fits (v Int128) ENGINE = Memory;
INSERT INTO mongo_wide_sum_fits VALUES (170141183460469231731687303715884105720), (1), (-5);
CREATE TABLE mongo_decimal256_sum (v Decimal256(0)) ENGINE = Memory;
INSERT INTO mongo_decimal256_sum SELECT toDecimal256('9000000000000000000000000000000000000000000000000000000000000000000000000000', 0) FROM numbers(7);
CREATE TABLE mongo_array_categories (id UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_array_categories VALUES (1);
CREATE TABLE mongo_variant_date (v Variant(DateTime64(3, 'UTC'), Int64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO mongo_variant_date SELECT fromUnixTimestamp64Milli(1000, 'UTC');
CREATE TABLE mongo_variant_bool (v Variant(Bool, UInt64)) ENGINE = Memory;
INSERT INTO mongo_variant_bool VALUES (true);
CREATE TABLE mongo_variant_number (v Variant(DateTime64(3, 'UTC'), Int64)) ENGINE = Memory;
INSERT INTO mongo_variant_number SELECT 5::Int64;

SET mutations_sync = 2;
SET enable_mongo_dialect = 1;
SET dialect = 'mongo';
db.mongo_wide_sum.aggregate([{"$group": {"_id": null, "total": {"$sum": "$v"}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_wide_sum_fits.aggregate([{"$group": {"_id": null, "total": {"$sum": "$v"}}}]);
db.mongo_decimal256_sum.aggregate([{"$group": {"_id": null, "total": {"$sum": "$v"}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_array_categories.aggregate([{"$project": {"_id": 0, "a": {"$concatArrays": [[true], [2]]}, "u": {"$setUnion": [[true], [1]]}, "c": {"$concatArrays": [[1], [2, 3]]}, "b": {"$concatArrays": [[true], [false]]}, "n": {"$concatArrays": [[1], null]}, "s": {"$concatArrays": [["x"], []]}}}]);
db.mongo_array_categories.aggregate([{"$project": {"_id": 0, "size": {"$size": {"$setUnion": [[true], [1]]}}}}]);
db.mongo_array_categories.deleteMany({"$expr": {"$eq": [{"$size": {"$setUnion": [[true], [1]]}}, 1]}});
db.mongo_variant_date.aggregate([{"$project": {"_id": 0, "d": {"$add": ["$v", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_variant_date.aggregate([{"$project": {"_id": 0, "d": {"$subtract": ["$v", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_variant_date.deleteMany({"$expr": {"$eq": [{"$toLong": {"$add": ["$v", 1]}}, 2000]}}); -- { serverError UNFINISHED }
db.mongo_variant_bool.aggregate([{"$project": {"_id": 0, "d": {"$add": ["$v", 1]}}}]); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
db.mongo_variant_number.aggregate([{"$project": {"_id": 0, "d": {"$add": ["$v", 1]}}}]);
SET dialect = 'clickhouse';

KILL MUTATION WHERE database = currentDatabase() AND table = 'mongo_variant_date' AND NOT is_done SYNC FORMAT Null;
SELECT count() FROM mongo_array_categories;
SELECT count() FROM mongo_variant_date;

DROP TABLE mongo_wide_sum;
DROP TABLE mongo_wide_sum_fits;
DROP TABLE mongo_decimal256_sum;
DROP TABLE mongo_array_categories;
DROP TABLE mongo_variant_date;
DROP TABLE mongo_variant_bool;
DROP TABLE mongo_variant_number;
