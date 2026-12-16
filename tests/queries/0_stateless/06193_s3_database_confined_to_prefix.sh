#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table name of an `S3` database is appended to its URL prefix, so a name starting with `/` cannot replace the prefix.

root_db="${CLICKHOUSE_DATABASE}_s3_root"
sub_db="${CLICKHOUSE_DATABASE}_s3_sub"
${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE $root_db ENGINE = S3('http://localhost:11111/test/', 'test', 'testtest');
    CREATE DATABASE $sub_db ENGINE = S3('http://localhost:11111/test/sub/', 'test', 'testtest');
"

function query()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} -q "$1" 2>&1)
    if [[ "$out" == *"Code: "* ]]; then echo 'error'; else echo "$out"; fi
}

query "SELECT count() FROM $root_db.\`a.tsv\`"
query "SELECT count() FROM $sub_db.\`//localhost:11111/test/a.tsv\`"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $root_db; DROP DATABASE $sub_db"
