#!/usr/bin/env bash
# `$$<variable>.<field>` reads a field of the element a `$map` or a `$filter` binds, and a computed
# `limit` of `$filter` that is not a number, such as a boolean, is refused like a literal one.
#
# Each query runs on its own: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS variable_fields;
    CREATE TABLE variable_fields (arr Array(Tuple(a Int64, b Tuple(c String)))) ENGINE = Memory;
    INSERT INTO variable_fields VALUES ([(10, tuple('x')), (20, tuple('y'))]);
"

run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1"
}

run_error() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1" 2>&1 | grep -o -m1 -E "$2" | head -n1
}

echo '-- a field of a variable'
run 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "v" : {"$map" : {"input" : "$arr", "as" : "x", "in" : "$$x.a"}}}}]);'
run 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "v" : {"$map" : {"input" : "$arr", "in" : "$$this.b.c"}}}}]);'
run 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "v" : {"$filter" : {"input" : "$arr", "as" : "x", "cond" : {"$gt" : ["$$x.a", 15]}}}}}]);'
echo '-- an undefined variable and an empty part of the path'
run_error 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "v" : {"$map" : {"input" : "$arr", "as" : "x", "in" : "$$y.a"}}}}]);' "undefined variable: 'y'"
run_error 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "v" : {"$map" : {"input" : "$arr", "as" : "x", "in" : "$$x..a"}}}}]);' "is not a valid variable path"

echo '-- a computed limit of $filter'
run 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : {"$literal" : 2}}}}}]);'
run 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : {"$literal" : null}}}}}]);'
run_error 'db.variable_fields.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : {"$literal" : true}}}}}]);' "must be a positive whole number or null"

${CLICKHOUSE_CLIENT} --query "DROP TABLE variable_fields"
