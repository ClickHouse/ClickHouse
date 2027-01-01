#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the polyglot dialect requires Rust

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql \
    -q "SELECT 7 / 2, 7 / 2.0, NULL::integer IS NULL, 'ClickHouse' ~* '^click'"
