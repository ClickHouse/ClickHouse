#!/usr/bin/env bash
# Tags: long, no-fasttest
# Tag long: One psql session per case; a session takes seconds in slow CI configurations.
# Tag no-fasttest: Needs the postgresql-client package for psql.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A PostgreSQL `COPY` option value may be written as an escape-string literal (`E'...'`). The handler
# decodes it with `convertPostgreSQLQuoting` (src/Server/PostgreSQLQuoting.cpp) before the `COPY`
# parser compares the value with the default of the chosen format. The escapes it decodes are the
# ones PostgreSQL defines for that syntax - `\b`, `\f`, `\n`, `\r`, `\t`, octal `\o[oo]`, hex
# `\xh[h]`, Unicode `\uXXXX` and `\UXXXXXXXX` - while a doubled quote stands for a single quote and
# any other escaped character stands for itself; see
# https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS-ESCAPE.
#
# The decoded bytes are what decides whether the command runs: a value equal to the default of the
# format is a no-op and the row is streamed, anything else is answered with an `ErrorResponse` that
# carries SQLSTATE `0A000` (feature_not_supported) and leaves the connection open. A Unicode escape
# with too few hex digits is a syntax error, as in PostgreSQL: the query fails, and the handler
# answers it with SQLSTATE `2F000`, also on an open connection.

PG_USER="postgresql_user_06072_${CLICKHOUSE_DATABASE}"
ERR_FILE="${CLICKHOUSE_TMP}/06072_stderr_${CLICKHOUSE_DATABASE}.txt"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${PG_USER};
CREATE USER ${PG_USER} HOST IP '127.0.0.1' IDENTIFIED WITH no_password;
CREATE TABLE ${CLICKHOUSE_DATABASE}.tbl_06072 (n UInt32, s Nullable(String)) ENGINE = Memory;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.tbl_06072 TO ${PG_USER};
INSERT INTO ${CLICKHOUSE_DATABASE}.tbl_06072 VALUES (1, NULL);
"

PSQL=(psql --host localhost --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${PG_USER}" --no-align --tuples-only --quiet -v VERBOSITY=sqlstate)

# One `COPY ... TO STDOUT WITH (<options>)` per line of stdin, each followed on the same connection
# by a `SELECT` that must answer `alive=1`. So a line is printed only when the server answered the
# `COPY` itself and the connection survived that answer:
#   `accepted <row>`      - the decoded value matched the default of the format, the row was streamed,
#                           the client exited 0 and wrote nothing to stderr;
#   `rejected <SQLSTATE>` - the server sent an `ErrorResponse` with that SQLSTATE and no data.
# Anything else - a connection that was refused or lost, a non-zero client status, a diagnostic that
# is not a single SQLSTATE line, a missing `alive=1` - prints `UNEXPECTED` with the client status and
# both streams, which never matches the reference.
copy_with_options()
{
    local options out st err copy alive
    while IFS= read -r options
    do
        out=$("${PSQL[@]}" \
            -c "COPY ${CLICKHOUSE_DATABASE}.tbl_06072 TO STDOUT WITH (${options});" \
            -c "SELECT concat('alive=', toString(count())) FROM ${CLICKHOUSE_DATABASE}.tbl_06072;" \
            2>"${ERR_FILE}")
        st=$?
        err=$(cat "${ERR_FILE}")
        alive=$(printf '%s\n' "${out}" | tail -n 1)
        copy=$(printf '%s\n' "${out}" | head -n -1)
        if [ "${st}" = 0 ] && [ "${alive}" = "alive=1" ] && [ -z "${err}" ] && [ -n "${copy}" ]
        then
            printf '%s => accepted %s\n' "${options}" "${copy}"
        elif [ "${st}" = 0 ] && [ "${alive}" = "alive=1" ] && [ -z "${copy}" ] \
            && [[ ${err} =~ ^ERROR:[[:space:]]+([0-9A-Z]{5})$ ]]
        then
            printf '%s => rejected %s\n' "${options}" "${BASH_REMATCH[1]}"
        else
            printf '%s => UNEXPECTED status=%s stdout=[%s] stderr=[%s]\n' "${options}" "${st}" "${out}" "${err}"
        fi
    done
}

# Every escape spelling of a tab - the delimiter of PostgreSQL's text format - decodes to that one
# byte, so each of these options is a no-op and the row is streamed. Each line takes a different arm
# of the decoder for the same result: two hex digits, one hex digit, `\uXXXX`, `\UXXXXXXXX` and
# octal. The last line is the `\\N` spelling of the default text NULL marker that libpq clients such
# as psycopg2 append, where `\\` stands for one backslash.
copy_with_options <<'OPTIONS'
DELIMITER E'\t'
DELIMITER E'\x09'
DELIMITER E'\x9'
DELIMITER E'\u0009'
DELIMITER E'\U00000009'
DELIMITER E'\11'
NULL E'\\N'
OPTIONS

# The same escapes spelling a comma and a double quote, which are the CSV defaults, and the plain
# CSV output for comparison. The decoded `NULL` value is visible in the output: `\x5c\x4e` are the
# two bytes `\N`, and that marker replaces the empty unquoted field CSV uses for a NULL by default.
# The last line sends the same hex comma to the text format, which shows that the escape really
# decoded to a comma and not to a tab: the pair of answers would flip if it had.
copy_with_options <<'OPTIONS'
FORMAT csv
FORMAT csv, DELIMITER E'\x2c'
FORMAT csv, QUOTE E'\U00000022'
FORMAT csv, NULL E'\x5c\x4e'
DELIMITER E'\x2C'
OPTIONS

# These values differ from the default, so the command is rejected: `\xN` has no hex digit, so it
# stands for `xN`; `\b\f\n\r` are control bytes other than a tab; `\111` is the octal spelling of
# `I`; `\9` is not an octal digit, so it stands for `9`; and `E''''` is a single quote. `\u5cN` has
# too few hex digits for a Unicode escape: PostgreSQL rejects it with "invalid Unicode escape", and
# so does the handler, as a failed query with SQLSTATE `2F000`.
copy_with_options <<'OPTIONS'
DELIMITER E'\xN'
DELIMITER E'\u5cN'
DELIMITER E'\b\f\n\r'
DELIMITER E'\111'
DELIMITER E'\9'
DELIMITER E''''
OPTIONS

rm -f "${ERR_FILE}"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE ${CLICKHOUSE_DATABASE}.tbl_06072;
DROP USER ${PG_USER};
"
