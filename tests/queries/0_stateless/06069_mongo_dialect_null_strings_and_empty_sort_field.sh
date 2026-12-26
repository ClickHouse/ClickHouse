#!/usr/bin/env bash
# `$toUpper`, `$toLower` and `$substrCP` return an empty string for a `null` input, as in Mongo,
# so a filter comparing them with an empty string does not select the row. An empty name of a
# sort field is refused.
#
# Each query runs on its own: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS null_strings;
    CREATE TABLE null_strings (id Int64, s Nullable(String)) ENGINE = Memory;
    INSERT INTO null_strings VALUES (1, NULL), (2, 'aBc');
"

run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1"
}

run_error() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1" 2>&1 | grep -o -m1 -E "$2" | head -n1
}

echo '-- a null input'
run 'db.null_strings.aggregate([{"$sort" : {"id" : 1}}, {"$project" : {"_id" : 0, "id" : 1, "u" : {"$toUpper" : "$s"}, "l" : {"$toLower" : "$s"}, "sub" : {"$substrCP" : ["$s", 0, 1]}, "bytes" : {"$substrBytes" : ["$s", 1, 2]}}}]);'
run 'db.null_strings.find({"$expr" : {"$ne" : [{"$toLower" : "$s"}, ""]}}, {"_id" : 0, "id" : 1});'
run 'db.null_strings.find({"$expr" : {"$eq" : [{"$substrCP" : ["$s", 0, 1]}, ""]}}, {"_id" : 0, "id" : 1});'

echo '-- an empty sort field'
run_error 'db.null_strings.find({}).sort({"" : 1});' 'must not be empty'
run_error 'db.null_strings.aggregate([{"$sort" : {"" : 1}}]);' 'must not be empty'

${CLICKHOUSE_CLIENT} --query "DROP TABLE null_strings"
