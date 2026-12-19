#!/usr/bin/env bash
# - A filter holds no operator at its top level but `$and`, `$or`, `$nor` and `$expr`: an aggregation
#   operator such as `$add` written without `$expr` is refused before `deleteMany` mutates anything,
#   rather than taken for a condition that every row satisfies.
# - `$slice` with a negative position before the beginning of the array starts at the beginning.
# - `$substr` with a negative length reads to the end of the string.
# - `$substrCP` refuses a negative count, both a literal and a computed one.
#
# The refused queries run on their own rather than in a `.sql` file with `-- { clientError ... }`
# hints: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS filter_operators;
    CREATE TABLE filter_operators (a UInt8, n Int64, l Int64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO filter_operators VALUES (1, -15, -1), (2, 1, 2), (3, -1, 0);
"

# Prints the error of a query without the error name and the stack trace. The `DB::Exception: `
# prefix is dropped, because the test runner rejects the word `Exception` in the standard output.
run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --mutations_sync 1 --query "$1" 2>&1 >/dev/null \
        | head -1 | sed -e 's/^Received exception.*//' -e 's/ (version .*//' -e 's/\. ([A-Z_]*)$//' -e 's/DB::Exception: //'
}

mongo() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1"
}

echo '-- unknown top level operators'
run 'db.filter_operators.deleteMany({"$or" : [{"$add" : [1, 2]}, {"a" : 99}]});'
run 'db.filter_operators.deleteMany({"$add" : [1, 2]});'
run 'db.filter_operators.find({"$mul" : [1, 2]});'
run 'db.filter_operators.find({"$where" : "true"});'
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM filter_operators"

echo '-- the known ones'
mongo 'db.filter_operators.find({"$or" : [{"a" : 1}, {"$expr" : {"$eq" : ["$a", 2]}}]}, {"_id" : 0, "a" : 1}).sort({"a" : 1});'
mongo 'db.filter_operators.find({"$nor" : [{"a" : 1}], "$and" : [{"a" : {"$lt" : 3}}]}, {"_id" : 0, "a" : 1});'

echo '-- $slice'
mongo 'db.filter_operators.aggregate([{"$sort" : {"a" : 1}}, {"$project" : {"_id" : 0, "before" : {"$slice" : [[1, 2, 3], -15, 2]}, "end" : {"$slice" : [[1, 2, 3], -2, 1]}, "past" : {"$slice" : [[1, 2, 3], 1, 5]}, "after" : {"$slice" : [[1, 2, 3], 5, 2]}, "field" : {"$slice" : [[1, 2, 3], "$n", 2]}}}]);'

echo '-- $substr'
mongo 'db.filter_operators.aggregate([{"$sort" : {"a" : 1}}, {"$project" : {"_id" : 0, "bytes" : {"$substr" : ["abcdef", 2, -1]}, "count" : {"$substrBytes" : ["abcdef", 2, 2]}, "field" : {"$substr" : ["abcdef", 2, "$l"]}}}]);'

echo '-- $substrCP'
mongo 'db.filter_operators.aggregate([{"$match" : {"a" : {"$gt" : 1}}}, {"$sort" : {"a" : 1}}, {"$project" : {"_id" : 0, "code_points" : {"$substrCP" : ["абвгде", 2, 3]}, "field_code_points" : {"$substrCP" : ["абвгде", 1, "$l"]}}}]);'
run 'db.filter_operators.aggregate([{"$project" : {"_id" : 0, "v" : {"$substrCP" : ["абвгде", 2, -1]}}}]);'
# A computed count is checked by the server, so the error is not on the first line `run` keeps.
mongo 'db.filter_operators.aggregate([{"$project" : {"_id" : 0, "v" : {"$substrCP" : ["абвгде", 1, "$l"]}}}]);' 2>&1 \
    | grep -o -m1 "The count of '\$substrCP' must not be negative"

${CLICKHOUSE_CLIENT} --query "DROP TABLE filter_operators"
