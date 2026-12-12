#!/usr/bin/env bash
# A field name inside a subdocument assigned by `$set` must not contain a dot or start with `$`, as
# for an inserted document: a nested field is stored in a column named by its dotted path, so
# `{"a": {"b.c": 1}}` would write the column of `{"a": {"b": {"c": 1}}}`.
#
# Each query runs on its own rather than in a `.sql` file with `-- { clientError ... }` hints: a
# comment is part of the query text in the Mongo dialect, so an annotation would change the query
# it annotates.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS docs;
    CREATE TABLE docs (id Int32, \`a.b.c\` Int32, \`a.b\` Int32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO docs VALUES (1, 0, 0);
"

# Prints the error of a query without the error name and the stack trace. The `DB::Exception: `
# prefix is dropped as well, because the test runner rejects the word `Exception` in the standard
# output of a test.
run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --query "$1" 2>&1 >/dev/null \
        | head -1 | sed -e 's/^Received exception.*//' -e 's/ (version .*//' -e 's/\. ([A-Z_]*)$//' -e 's/DB::Exception: //'
}

run 'db.docs.updateMany({}, {"$set" : {"a" : {"b.c" : 1}}});'
run 'db.docs.updateMany({}, {"$set" : {"a" : {"$b" : 1}}});'
run 'db.docs.updateMany({}, {"$set" : {"a" : {"x" : {"b.c" : 1}}}});'

# Nothing was written, and no mutation was created.
${CLICKHOUSE_CLIENT} --query "SELECT id, \`a.b.c\`, \`a.b\` FROM docs"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'docs'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE docs"
