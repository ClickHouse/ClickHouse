#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: the test needs two databases with the deprecated `Ordinary` engine,
#   whose dictionaries have no UUID. A Replicated database (and therefore Cloud) has no such engine.

# Creating a database with the deprecated `Ordinary` engine emits a warning, and so does the
# duplicate loader name that this test provokes.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Inside the external dictionaries loader an object is identified by one flattened string. For a
# database whose tables have no UUID that string is `<database>.<name>` (StorageID::getShortName),
# so the dictionaries `a`.`b.c` and `a.b`.`c` both claim the loader name `a.b.c`.
#
# What this test asserts:
#   1. CREATE DICTIONARY refuses a name that another dictionary already claims in the loader, with
#      the error DICTIONARY_ALREADY_EXISTS, see docs/reference/statements/create/dictionary.mdx.
#   2. No dictionary is lost while two configurations claim one loader name: both tables stay in
#      system.tables, and once the loader names are distinct again the loader lists both of them.
#
# The collision itself is set up with RENAME DICTIONARY (docs/reference/statements/rename.mdx),
# which today performs no such check. Whether that rename should be refused is a question about
# the server, not about this test, so the outcome of the two RENAME statements is deliberately not
# asserted: the test asserts only the two properties above, which hold either way.

db="${CLICKHOUSE_DATABASE}_d"
inner="${CLICKHOUSE_DATABASE}_d.b"
layout="(id UInt64, s String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"
dbs="database = '${db}' OR database = '${inner}'"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS \`${inner}\` SYNC"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS \`${db}\` SYNC"
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --allow_deprecated_database_ordinary 1 --query "
    CREATE DATABASE \`${db}\` ENGINE = Ordinary;
    CREATE DATABASE \`${inner}\` ENGINE = Ordinary;
"

${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${inner}\`.c ${layout}"
${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${db}\`.other ${layout}"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'dictionaries before', count() FROM system.dictionaries WHERE ${dbs}
"

# 1. The new dictionary would claim the loader name that the first one already holds.
${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${db}\`.\`b.c\` ${layout}" 2>&1 |
    grep -o -m1 -F 'DICTIONARY_ALREADY_EXISTS'

# Set up the collision. The outcome of this statement is not asserted.
${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${db}\`.other TO \`${db}\`.\`b.c\`" 2>/dev/null

# 2. Neither of the two tables is lost while the configurations claim one loader name.
${CLICKHOUSE_CLIENT} --query "SELECT 'tables', count() FROM system.tables WHERE ${dbs}"

# Make the loader names distinct again. The outcome of this statement is not asserted either.
${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${db}\`.\`b.c\` TO \`${db}\`.other" 2>/dev/null

${CLICKHOUSE_CLIENT} --query "
    SELECT 'dictionaries at the end', count() FROM system.dictionaries WHERE ${dbs}
"
