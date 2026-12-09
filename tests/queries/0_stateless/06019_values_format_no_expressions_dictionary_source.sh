#!/usr/bin/env bash

# The `Values` format can interpret SQL expressions found in the data. A query does it with the access rights
# of its user. A dictionary is loaded with a context that has no user, so an expression in what its source
# returns would run with unrestricted access on behalf of whoever wrote the data, e.g. a subquery would
# read any table. Only literals are accepted there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR:?}"
mkdir -p "${DATA_DIR}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE secret (s String) ENGINE = Memory;
    INSERT INTO secret VALUES ('top secret');
"

# The value `1e1` is a literal which the streaming parser of `UInt64` does not take,
# so it goes through the SQL parser as the expressions do.
echo "(1, 'a literal'), (1e1, 'a literal for the SQL parser')" > "${DATA_DIR}/literals.values"
echo "(2, (SELECT s FROM ${CLICKHOUSE_DATABASE}.secret))" > "${DATA_DIR}/subquery.values"
echo "(3, concat('a ', 'function'))" > "${DATA_DIR}/function.values"

echo "--- A query of a user interprets the expressions, with the access rights of the user"
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM file('${DATA_DIR}/*.values', 'Values', 'k UInt64, v String') ORDER BY k
"

echo "--- The source of a dictionary does not"
for name in literals subquery function; do
    $CLICKHOUSE_CLIENT -q "
        CREATE DICTIONARY dict_${name} (k UInt64, v String)
        PRIMARY KEY k
        SOURCE(FILE(path '${DATA_DIR}/${name}.values' format 'Values'))
        LAYOUT(FLAT())
        LIFETIME(0)
    "
done

$CLICKHOUSE_CLIENT -q "SELECT k, dictGet('dict_literals', 'v', k) FROM (SELECT arrayJoin([1, 10])::UInt64 AS k)"

# Prints either the refusal, or what the expression returned if it was interpreted.
function get()
{
    $CLICKHOUSE_CLIENT -q "SELECT dictGet('dict_$1', 'v', $2::UInt64)" 2>&1 \
        | grep -o -m1 -e "Only literals are accepted" -e "top secret" -e "a function"
}

get subquery 2
get function 3

$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY dict_literals;
    DROP DICTIONARY dict_subquery;
    DROP DICTIONARY dict_function;
"

rm -rf "${DATA_DIR:?}"
