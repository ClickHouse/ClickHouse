#!/usr/bin/env bash
# `$rename` leaves the target alone in a row without the source field, `$regex` does not match a
# field that is not a string instead of failing the query, and the `options` of a
# `$regularExpression` must be a string.
#
# The queries run through the client rather than in a `.sql` file, because a comment is part of the
# query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mongo() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --mutations_sync 2 --query "$1"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE renamed (id Int32, a Nullable(Int32), b Nullable(Int32), c Int32, d Int32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO renamed VALUES (1, 5, 9, 3, 30), (2, NULL, 7, 0, 40);
    CREATE TABLE docs (id Int32, \`profile.name\` String, \`profile.age\` Int32, \`user.name\` String, \`user.age\` Int32, \`user.x\` Int32)
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO docs VALUES (1, 'alpha', 30, 'u', 1, 5), (2, '', 0, 'v', 2, 6);
    CREATE TABLE typed (id Int32, age Int32, s String, f FixedString(4), dyn Dynamic, arr Array(String)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO typed VALUES (1, 12, 'abc', 'ab', 12, ['x', '1z']), (2, 13, '1bc', '1b', '1q', []);
"

echo '-- $rename of a missing source keeps the target'
mongo 'db.renamed.updateMany({}, {"$rename" : {"a" : "b", "c" : "d"}});'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM renamed ORDER BY id"

echo '-- $rename of a missing subdocument keeps the target subdocument'
mongo 'db.docs.updateMany({}, {"$rename" : {"profile" : "user"}});'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM docs ORDER BY id"

echo '-- $regex on a field that is not a string'
mongo 'db.typed.find({"age" : {"$regex" : "^1"}}, {"id" : 1});'
mongo 'db.typed.find({"s" : {"$regex" : "^1"}}, {"id" : 1});'
mongo 'db.typed.find({"f" : {"$regex" : "^1b$"}}, {"id" : 1});'
mongo 'db.typed.find({"dyn" : {"$regex" : "^1"}}, {"id" : 1});'
mongo 'db.typed.find({"arr" : {"$regex" : "^1"}}, {"id" : 1});'

echo '-- the options of $regularExpression'
mongo 'db.typed.find({"s" : {"$regex" : {"$regularExpression" : {"pattern" : "^A", "options" : "i"}}}}, {"id" : 1});'
mongo 'db.typed.find({"s" : {"$regex" : {"$regularExpression" : {"pattern" : "^a", "options" : 1}}}});' 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1
