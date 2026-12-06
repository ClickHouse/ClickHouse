#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

work_dir=$(mktemp -d "$CLICKHOUSE_TMP/local-missing-config.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT

(
    cd "$work_dir"
    cat > config.xml <<'XML'
<clickhouse>
    <macros>
        <config_source>discovered</config_source>
    </macros>
</clickhouse>
XML

    $CLICKHOUSE_LOCAL --path ./data --query "SELECT getMacro('config_source')"

    if $CLICKHOUSE_LOCAL --path ./data --config-file missing.xml --query 'SELECT 1' >query.out 2>query.err; then
        echo 'Expected the missing explicit config to stop startup' >&2
        exit 1
    fi

    test ! -s query.out
    grep -Fq 'Configuration file missing.xml' query.err
    grep -Fq '(FILE_DOESNT_EXIST)' query.err
    echo 'FILE_DOESNT_EXIST'
)
