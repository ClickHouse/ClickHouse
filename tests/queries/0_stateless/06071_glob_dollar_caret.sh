#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"
echo 1 > "$DIR/a\$b_1.csv"
echo 1 > "$DIR/a^b_1.csv"

${CLICKHOUSE_LOCAL} --query "SELECT count() FROM file('$DIR/a\$b_*.csv', 'CSV', 'x UInt8')"
${CLICKHOUSE_LOCAL} --query "SELECT count() FROM file('$DIR/a^b_*.csv', 'CSV', 'x UInt8')"

# No other character has a meaning of its own either, apart from the glob syntax (`*`, `?`, `{`, `}`):
# every glob below matches the one file it is spelled after, although all of the files are in the directory.
CHARS=(' ' '!' '"' '#' '$' '%' '&' "'" '(' ')' '+' ',' '-' '.' ':' ';' '<' '=' '>' '@' '[' ']' '^' '_' '`' '|' '~' "\\")

for char in "${CHARS[@]}"
do
    echo 1 > "$DIR/c${char}d_1.csv"
done

# The paths are passed as query parameters, so that they do not have to be quoted for SQL;
# a backslash is doubled, because a parameter is read as an escaped string.
# All the globs go to one `clickhouse-local`: starting it for every character would take most of the time of the test.
PARAMS=()
QUERIES=""
for i in "${!CHARS[@]}"
do
    char="${CHARS[i]}"
    PARAMS+=("--param_path${i}" "$DIR/c${char//\\/\\\\}d_*.csv")
    QUERIES+="SELECT _file, count() FROM file({path${i}:String}, 'CSV', 'x UInt8') GROUP BY _file ORDER BY _file;"
done
${CLICKHOUSE_LOCAL} "${PARAMS[@]}" --query "$QUERIES"

rm -rf "$DIR"
