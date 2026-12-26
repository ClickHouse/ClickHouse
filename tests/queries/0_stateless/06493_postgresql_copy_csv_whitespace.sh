#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Requires postgresql-client

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eo pipefail

PG_USER="postgresql_user_06493_${CLICKHOUSE_DATABASE}"

cleanup() {
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS copy_ws; DROP USER IF EXISTS ${PG_USER};"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "
CREATE USER ${PG_USER} HOST IP '127.0.0.1' IDENTIFIED WITH no_password;
CREATE TABLE copy_ws (id UInt32, lc LowCardinality(String), s Nullable(String)) ENGINE = Memory;
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.copy_ws TO ${PG_USER};
"

PSQL=(psql --host localhost --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${PG_USER}" --no-align --tuples-only --quiet)

printf '%s\n' 'id,lc,s' '1,  padded  ,  padded  ' $'2,\tTab\t,\tTab\t' \
    $'3," \tquoted\t "," \tquoted\t "' $'4, \t , \t ' '5,"",""' '6,plain,' |
    "${PSQL[@]}" -v ON_ERROR_STOP=1 -c "SET input_format_csv_trim_whitespaces = 1" -c "COPY copy_ws FROM STDIN CSV HEADER"

${CLICKHOUSE_CLIENT} -q "
SELECT id, hex(lc), ifNull(hex(s), 'NULL'), length(s) FROM copy_ws ORDER BY id;
"

# Ordinary CSV still trims a plain string by default.
${CLICKHOUSE_CLIENT} --query "SELECT hex(a) FROM format(CSV, 'a String, b UInt8', '  padded  ,1')"
# An explicit opt-out applies to both string types.
${CLICKHOUSE_CLIENT} --input_format_csv_trim_whitespaces=0 --query \
    "SELECT hex(a), hex(b) FROM format(CSV, 'a String, b LowCardinality(String)', '  padded  ,  padded  ')"
