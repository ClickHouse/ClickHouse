#!/usr/bin/env bash
# `$pull` of the `mongo` dialect removes the elements equal to a value, or the elements that match a
# document of query operators. A condition that is `NULL` for an element does not match it, so the
# element is kept, except for `$ne`, which matches `null` as it does in a filter. A condition on the
# fields of an array of documents is refused, as it is in `$elemMatch`.
#
# The errors run through the shell rather than through a `-- { serverError ... }` hint: a comment
# is part of the query text in the Mongo dialect, so an annotation would change the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS pull_conditions;
    CREATE TABLE pull_conditions (id Int64, arr Array(Nullable(Int64)), tags Array(String)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO pull_conditions VALUES
        (1, [1, NULL, 5, 7, 9], ['red', 'green', 'blue']),
        (2, [1, NULL, 5, 7, 9], ['red', 'green', 'blue']),
        (3, [1, NULL, 5, 7, 9], ['red', 'green', 'blue']),
        (4, [1, NULL, 5, 7, 9], ['red', 'green', 'blue']);
"

mongo() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --mutations_sync 2 --query "$1" 2>&1 \
        | sed -e 's/^Received exception.*//' -e 's/ (version .*//' -e 's/\. ([A-Z_]*)$//' -e 's/^Code: [0-9]*\. //' -e 's/DB::Exception: //' \
        | grep -v '^$'
}

mongo 'db.pull_conditions.updateMany({"id" : 1}, {"$pull" : {"arr" : {"$gte" : 5}}});'
mongo 'db.pull_conditions.updateMany({"id" : 2}, {"$pull" : {"arr" : {"$gt" : 1, "$lt" : 9}, "tags" : {"$regex" : "^gr"}}});'
mongo 'db.pull_conditions.updateMany({"id" : 3}, {"$pull" : {"arr" : {"$in" : [1, 9]}, "tags" : {"$nin" : ["red"]}}});'
mongo 'db.pull_conditions.updateMany({"id" : 4}, {"$pull" : {"arr" : {"$ne" : 5}}});'
${CLICKHOUSE_CLIENT} --query "SELECT id, arr, tags FROM pull_conditions ORDER BY id"

echo '-- a condition on the fields of an array of documents'
mongo 'db.pull_conditions.updateMany({}, {"$pull" : {"arr" : {"x" : 1}}});'
mongo 'db.pull_conditions.updateMany({}, {"$pull" : {"arr" : {"$gte" : 1, "x" : 1}}});'
echo '-- an empty document'
mongo 'db.pull_conditions.updateMany({}, {"$pull" : {"arr" : {}}});'
${CLICKHOUSE_CLIENT} --query "SELECT id, arr, tags FROM pull_conditions ORDER BY id"

${CLICKHOUSE_CLIENT} --query "DROP TABLE pull_conditions"
