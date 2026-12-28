#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Requires postgresql-client

# The PostgreSQL wire reports `standard_conforming_strings = on`, so a client escapes a value by doubling
# its quotes and keeps backslashes as they are. The server must read string constants and quoted
# identifiers by the same rules: a value never ends its constant early.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The user name must be unique per test run: the flaky check runs this test many times concurrently.
PG_USER="postgresql_user_06074_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${PG_USER};
CREATE USER ${PG_USER} HOST IP '127.0.0.1' IDENTIFIED WITH no_password;
CREATE TABLE items (owner String, name String) ENGINE = Memory;
CREATE TABLE other (s String) ENGINE = Memory;
CREATE TABLE written (s String) ENGINE = Memory;
INSERT INTO items VALUES ('alice', 'item of alice');
INSERT INTO other VALUES ('row of other');
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${PG_USER};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.written TO ${PG_USER};
"

function run_psql()
{
    psql --host 127.0.0.1 --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${PG_USER}" \
        --no-psqlrc --no-align --quiet --pset footer=off "$@" 2>&1 | sed -E 's/^ERROR: .*/ERROR/; s/^DB::Exception: //'
}

# All cases run in one psql session: a session builds the emulated `pg_catalog` before its first statement,
# which takes seconds in slow CI configurations. psql sends each `-c` as it is, as one simple-query message.
# Before it, `\echo` prints the title of the case from a single-quoted argument, where psql reads `''` as `'`
# and `\\` as `\`.
PSQL_ARGS=()
function add_case()
{
    local title=${1//\\/\\\\}
    PSQL_ARGS+=(-c "\\echo '> ${title//\'/\'\'}'" -c "$2")
}

# Each line is one simple-query message. Syntax that PostgreSQL does not have keeps its ClickHouse meaning
# (`//` comments, backtick and Unicode quotes); `# ` is rejected, it is an operator in PostgreSQL. Inline rows
# after `INSERT ... FORMAT <name>` are rejected: rows go through `COPY ... FROM STDIN`, `VALUES` rows are SQL literals.
while IFS= read -r query; do
    add_case "${query}" "${query}"
done <<'SQL'
SELECT name FROM items WHERE owner = '\'' UNION ALL SELECT s FROM other --'
SELECT name FROM items WHERE owner = '\''; SELECT s FROM other -- '
SELECT 'a\b' AS s, length('a\b') AS len, 'it''s' AS q, '\' AS bs, 'x -- y /* z */' AS c
SELECT E'a\tb' = concat('a', char(9), 'b') AS tab, E'it\'s' AS q, E'\\' AS bs, E'\q' AS other, E'\x41\101\u0042\U00000043' AS abcd, E'\uD83D\uDE00' = char(0xF0, 0x9F, 0x98, 0x80) AS pair
SELECT 1 AS "a\b", 2 AS "x""y", "a\b" FROM (SELECT 3 AS "a\b")
SELECT $$a\b'c$$ AS d, $tag$x$$y$tag$ AS t, length($$\$$) AS len
SELECT 'x`y' AS backtick, '‘q’ “w”' AS unicode_quotes, length('#!') AS hash
SELECT 1 AS one // note don't remove
SELECT 1 AS `isn't`, 2 AS `a\`b`, ‘it's’ AS u, “x” FROM (SELECT 3 AS x)
SELECT 5 # 3
COPY (SELECT CAST(NULL AS Nullable(String)) AS v) TO STDOUT WITH (NULL '\N')
COPY (SELECT CAST(NULL AS Nullable(String)) AS v) TO STDOUT WITH (NULL E'\\N')
COPY (SELECT CAST(NULL AS Nullable(String)) AS v) TO STDOUT WITH (NULL '\\N')
SELECT U&'d\0061t'
SELECT 'unterminated
SELECT $1$x$1$
INSERT INTO written FORMAT JSONEachRow {"s":"x\ny"}
INSERT INTO written FORMAT TSV z
INSERT INTO written FORMAT JSONEachRow {"s":"a\"; SELECT 'not executed' AS x; --"}
EXPLAIN INSERT INTO written FORMAT CSV z
INSERT INTO written FORMAT Values ('values row')
SQL

# A `//` comment with quotes in it must not hide the next line.
add_case "two lines with // comments that contain quotes" "SELECT number FROM numbers(3) // don't expand
WHERE number = 0 // don't remove"

# A string constant continues after whitespace with a newline in it, also in the `E` and bit-string forms.
add_case "string constants continued on the next line" "SELECT 'a'
'b' AS s, E'first'
'it\'s' AS e, 'x' -- comment
'y' AS c, X'1F'
'2A' = x'1F2A' AS bits"

# A vertical tab before the newline is horizontal whitespace for PostgreSQL 17.
add_case "string constant continued after a vertical tab and a newline" "$(printf "SELECT 'a'\v\n'b' AS s")"

# `-f -` reads these statements from stdin, so they go through the statement splitter of psql.
PSQL_ARGS+=(-c "\\echo '> PREPARE and EXECUTE'" -f -)
add_case "INSERT VALUES" "INSERT INTO written VALUES ('a\b'), (E'c\td'), ('e''f'), (\$\$g\\h\$\$)"

run_psql "${PSQL_ARGS[@]}" <<'SQL'
PREPARE p AS SELECT concat($1, 'x\y') AS v;
EXECUTE p('a\b');
DEALLOCATE p;
SQL
${CLICKHOUSE_CLIENT} -q "SELECT s, length(s) FROM written ORDER BY s"

${CLICKHOUSE_CLIENT} -q "DROP USER ${PG_USER}"
