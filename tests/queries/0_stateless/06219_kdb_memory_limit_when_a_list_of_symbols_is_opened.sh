#!/usr/bin/env bash

# An INSERT that creates a kdb+ table with a column of symbols opens the list of the symbols of the database, which takes
# memory. If the limit of memory of the query is reached there, the query fails with an exception: the files that it wrote
# are undone, and what undoes them must not look for a list that was not opened.
#
# Where the limit is reached depends on its value and on the build, so the INSERT is run with many limits. All of them are
# run by one `clickhouse-local`, which is alive at the end; the server of the tests is not put at risk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK"
mkdir -p "$WORK"

for limit in $(seq 100000 2000 500000)
do
    echo "INSERT INTO FUNCTION kdb('$WORK/db_$limit', 't') SELECT toLowCardinality('abc') AS s SETTINGS max_memory_usage = $limit, max_untracked_memory = 1;"
done > "$WORK/queries.sql"
echo "SELECT 'the process is alive';" >> "$WORK/queries.sql"

${CLICKHOUSE_LOCAL} --path "$WORK/state" --enable_kdb 1 --ignore-error --queries-file "$WORK/queries.sql" 2> "$WORK/errors.txt"
echo "exit code: $?"

# How many of the limits are too low for the INSERT depends on the build: a build with a sanitizer counts less memory
# for a query, and none of these limits is reached there. So the number of the inserts that reached the limit is not printed.
# An INSERT fails with this error and with no other one, and some of the limits are enough in every build.
echo "other errors: $(grep 'Code:' "$WORK/errors.txt" | grep -vc MEMORY_LIMIT_EXCEEDED)"
echo "tables that were created: $(find "$WORK" -mindepth 2 -maxdepth 2 -name t -type d | wc -l | sed 's/^[1-9][0-9]*$/some/')"
# A table that was not created has left nothing but, at most, the list of symbols of its database.
echo "directories without the table that have something else than the list of symbols: $(find "$WORK" -mindepth 2 -maxdepth 2 -path '*/db_*' ! -name t ! -name sym | wc -l)"

rm -rf "$WORK"
