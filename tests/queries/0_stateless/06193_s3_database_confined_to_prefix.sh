#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table of an `S3` database with a URL prefix must stay under that prefix.

s3_db="${CLICKHOUSE_DATABASE}_s3"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $s3_db ENGINE = S3('http://localhost:11111/test/', 'test', 'testtest')"

function query()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} -q "$1" 2>&1)
    if [[ "$out" == *"Code: "* ]]; then grep -o -m1 '([A-Z_][A-Z_]*)' <<< "$out" | tail -1; else echo "$out"; fi
}

echo '-- inside'
query "SELECT count() FROM $s3_db.\`a.tsv\`"
query "EXISTS TABLE $s3_db.\`a.tsv\`"
query "EXISTS TABLE $s3_db.\`report,part-{a,b}.csv\`"
query "EXISTS TABLE $s3_db.\`{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}.csv\`"

echo '-- outside of the prefix'
query "SELECT count() FROM $s3_db.\`../test/a.tsv\`"
query "SELECT count() FROM $s3_db.\`/test/a.tsv\`"
query "SELECT count() FROM $s3_db.\`//localhost:11111/test/a.tsv\`"
query "SELECT count() FROM $s3_db.\`{..,x}/test/a.tsv\`"
query "EXISTS TABLE $s3_db.\`../test/a.tsv\`"
query "EXISTS TABLE $s3_db.\`{..,x}/test/a.tsv\`"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $s3_db"
