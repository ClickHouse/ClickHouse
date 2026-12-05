#!/usr/bin/env bash
# The Mongo dialect:
# - starts a `$slice` at the beginning of the array when its negative position reaches before it;
# - unwinds a `Map` field, which is a document, into itself rather than into its keys and values;
# - rejects a `$unionWith` that would turn a boolean inside a `Tuple`, a `Map` or an array into a number;
# - takes the absolute value of a negative `limit`, also of the smallest 64-bit integer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mongo() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --output_format_json_quote_64bit_integers 0 --format JSONEachRow "$@"
}

# Prints the name of the error of a query.
err() {
    mongo "$@" 2>&1 >/dev/null | grep -oE '\([A-Z_]+\)$' | head -1
}

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mongo_s;
    DROP TABLE IF EXISTS mongo_tuple_bool;
    DROP TABLE IF EXISTS mongo_tuple_bool_2;
    DROP TABLE IF EXISTS mongo_tuple_int;
    DROP TABLE IF EXISTS mongo_map_bool;
    DROP TABLE IF EXISTS mongo_map_int;
    DROP TABLE IF EXISTS mongo_array_bool;
    DROP TABLE IF EXISTS mongo_array_int;
    CREATE TABLE mongo_s (id Int32, a Array(Int32), m Map(String, Int32)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO mongo_s VALUES (1, [1, 2, 3], map('a', 1, 'b', 2)), (2, [], map());
    CREATE TABLE mongo_tuple_bool (v Tuple(flag Bool, name String)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_tuple_bool_2 (v Tuple(flag Bool, name String)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_tuple_int (v Tuple(flag Int32, name String)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_map_bool (v Map(String, Bool)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_map_int (v Map(String, Int64)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_array_bool (v Array(Tuple(flag Nullable(Bool)))) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mongo_array_int (v Array(Tuple(flag Nullable(Float64)))) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO mongo_tuple_bool VALUES ((true, 'a'));
    INSERT INTO mongo_tuple_bool_2 VALUES ((false, 'b'));
    INSERT INTO mongo_tuple_int VALUES ((1, 'c'));
    INSERT INTO mongo_map_bool VALUES (map('k', true));
    INSERT INTO mongo_map_int VALUES (map('k', 1));
    INSERT INTO mongo_array_bool VALUES ([(true)]);
    INSERT INTO mongo_array_int VALUES ([(1)]);
"

echo '-- $slice with a negative position'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "oversized" : {"$slice" : [[1, 2, 3], -15, 2]}, "ordinary" : {"$slice" : [[1, 2, 3], -2, 1]}, "exact" : {"$slice" : [[1, 2, 3], -3, 5]}}}]);'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "oversized" : {"$slice" : ["$a", -15, 2]}, "ordinary" : {"$slice" : ["$a", -2, 1]}, "positive" : {"$slice" : ["$a", 1, 5]}}}]);'
echo '-- the array of a $slice is an expression'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "s" : {"$slice" : [{"$concatArrays" : ["$a", [7]]}, -9, 2]}}}]);'
echo '-- the two argument form'
mongo --query 'db.mongo_s.aggregate([{"$match" : {"id" : 1}}, {"$project" : {"_id" : 0, "first" : {"$slice" : ["$a", 2]}, "last" : {"$slice" : ["$a", -2]}, "all" : {"$slice" : ["$a", -15]}}}]);'

echo '-- $unwind of a Map'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "id" : 1, "m" : 1}}, {"$unwind" : "$m"}]);'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "id" : 1, "m" : 1}}, {"$unwind" : {"path" : "$m", "includeArrayIndex" : "i"}}]);'
mongo --query 'db.mongo_s.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "id" : 1, "m" : 1}}, {"$unwind" : {"path" : "$m", "includeArrayIndex" : "i", "preserveNullAndEmptyArrays" : true}}]);'

echo '-- $unionWith of a nested boolean and a nested number'
err --query 'db.mongo_tuple_bool.aggregate([{"$unionWith" : "mongo_tuple_int"}]);'
err --query 'db.mongo_map_bool.aggregate([{"$unionWith" : "mongo_map_int"}]);'
err --query 'db.mongo_array_bool.aggregate([{"$unionWith" : "mongo_array_int"}]);'
err --query 'db.mongo_tuple_bool.aggregate([{"$project" : {"w" : "$v"}}, {"$unionWith" : {"coll" : "mongo_tuple_int", "pipeline" : [{"$project" : {"w" : "$v"}}]}}]);'
err --query 'db.mongo_map_bool.aggregate([{"$project" : {"w" : "$v"}}, {"$unionWith" : {"coll" : "mongo_map_int", "pipeline" : [{"$project" : {"w" : "$v"}}]}}]);'
echo '-- $unionWith of nested booleans'
mongo --query 'db.mongo_tuple_bool.aggregate([{"$unionWith" : "mongo_tuple_bool_2"}, {"$sort" : {"v.name" : 1}}]);' 2>&1
mongo --query 'db.mongo_tuple_bool.aggregate([{"$project" : {"w" : "$v"}}, {"$unionWith" : {"coll" : "mongo_tuple_bool_2", "pipeline" : [{"$project" : {"w" : "$v"}}]}}, {"$group" : {"_id" : null, "n" : {"$sum" : 1}}}]);' 2>&1

echo '-- a negative limit'
mongo --query 'db.mongo_s.find({}, {"id" : 1}).sort({"id" : 1}).limit(-1);'
mongo --query 'db.mongo_s.find({}, {"id" : 1}).sort({"id" : 1}).limit(-9223372036854775808);'

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE mongo_s;
    DROP TABLE mongo_tuple_bool;
    DROP TABLE mongo_tuple_bool_2;
    DROP TABLE mongo_tuple_int;
    DROP TABLE mongo_map_bool;
    DROP TABLE mongo_map_int;
    DROP TABLE mongo_array_bool;
    DROP TABLE mongo_array_int;
"
