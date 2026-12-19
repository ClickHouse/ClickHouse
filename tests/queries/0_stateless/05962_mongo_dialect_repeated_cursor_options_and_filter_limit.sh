#!/usr/bin/env bash
# A cursor option called again replaces the earlier call, as on a Mongo cursor: the last `.limit`,
# `.skip` and `.sort` of a `find` are the ones taken. And the `limit` of `$filter` must be a
# positive whole number or `null`: a zero or negative one is refused rather than passed to
# `arraySlice`, which would answer a truncated array.
#
# Each query runs on its own: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS cursor_options;
    CREATE TABLE cursor_options (a Int64) ENGINE = Memory;
    INSERT INTO cursor_options VALUES (1), (2), (3);
"

run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1"
}

run_error() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1" 2>&1 | grep -o -m1 "must be a positive whole number or null" | head -n1
}

echo '-- repeated limit'
run 'db.cursor_options.find({}, {"_id" : 0, "a" : 1}).sort({"a" : 1}).limit(1).limit(2);'
echo '-- a later limit of zero is no limit'
run 'db.cursor_options.find({}, {"_id" : 0, "a" : 1}).sort({"a" : 1}).limit(1).limit(0);'
echo '-- repeated skip'
run 'db.cursor_options.find({}, {"_id" : 0, "a" : 1}).sort({"a" : 1}).skip(1).skip(2);'
echo '-- repeated sort'
run 'db.cursor_options.find({}, {"_id" : 0, "a" : 1}).sort({"a" : 1}).sort({"a" : -1});'

echo '-- the limit of $filter'
run 'db.cursor_options.aggregate([{"$match" : {"a" : 1}}, {"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : 2}}}}]);'
run 'db.cursor_options.aggregate([{"$match" : {"a" : 1}}, {"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : null}}}}]);'
run 'db.cursor_options.aggregate([{"$match" : {"a" : 1}}, {"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : "$a"}}}}]);'
run_error 'db.cursor_options.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : 0}}}}]);'
run_error 'db.cursor_options.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : -1}}}}]);'
run_error 'db.cursor_options.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : 1.5}}}}]);'
run_error 'db.cursor_options.aggregate([{"$project" : {"_id" : 0, "x" : {"$filter" : {"input" : [1, 2, 3], "cond" : true, "limit" : {"$subtract" : ["$a", 3]}}}}}]);'

${CLICKHOUSE_CLIENT} --query "DROP TABLE cursor_options"
