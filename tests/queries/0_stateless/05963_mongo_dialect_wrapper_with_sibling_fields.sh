#!/usr/bin/env bash
# A document whose first field is an Extended JSON wrapper such as `$numberLong` is replaced by the
# value it wraps. A document with more fields next to the wrapper is not a wrapper: converting it
# dropped the other fields of an acknowledged insert, so it is refused. The order of the fields does
# not matter for a document that is not a wrapper, which keeps all of them.
#
# Each query runs on its own: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS wrapper_siblings;
    CREATE TABLE wrapper_siblings (id Int64, events Array(JSON)) ENGINE = Memory;
"

run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1"
}

run_error() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1" 2>&1 | grep -o -m1 "must have no other fields"
}

echo '-- a wrapper alone is converted'
run 'db.wrapper_siblings.insertOne({"id" : 1, "events" : [{"n" : {"$numberLong" : "1"}}]});'
echo '-- a wrapper with siblings is refused'
run_error 'db.wrapper_siblings.insertOne({"id" : 2, "events" : [{"n" : {"$numberLong" : "1", "keep" : 2}}]});'
run_error 'db.wrapper_siblings.insertOne({"id" : 3, "events" : [{"n" : {"$date" : "2020-01-01T00:00:00Z", "keep" : 2}}]});'
run_error 'db.wrapper_siblings.aggregate([{"$project" : {"_id" : 0, "x" : {"$literal" : {"n" : {"$numberLong" : "1", "keep" : 2}}}}}]);'

${CLICKHOUSE_CLIENT} --query "SELECT id, toJSONString(events) FROM wrapper_siblings ORDER BY id"
${CLICKHOUSE_CLIENT} --query "DROP TABLE wrapper_siblings"
