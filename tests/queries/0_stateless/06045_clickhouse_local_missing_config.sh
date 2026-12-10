#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

work_dir=$(mktemp -d "$CLICKHOUSE_TMP/local-missing-config.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT

(
    cd "$work_dir"
    # CSV output confirms that omitting `--config-file` loads `config.xml`.
    printf '%s\n' '<clickhouse><format>CSV</format></clickhouse>' > config.xml
    $CLICKHOUSE_LOCAL --path ./data --query 'SELECT 1, 2'

    # A missing explicit config must stop startup even when `config.xml` is available.
    if $CLICKHOUSE_LOCAL --path ./data --config-file missing.xml --query 'SELECT 1' >query.out 2>query.err; then
        echo 'Expected the missing explicit config to stop startup' >&2
        exit 1
    fi

    test ! -s query.out
    grep -Fq 'Configuration file missing.xml' query.err
    grep -Fq '(FILE_DOESNT_EXIST)' query.err
    echo 'FILE_DOESNT_EXIST'
)
