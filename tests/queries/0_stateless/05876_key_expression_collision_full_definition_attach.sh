#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A full-definition ATTACH is checked like CREATE: a key expression cannot have the name of a stored column.
# The server does not support such an ATTACH, so it runs in clickhouse-local.
${CLICKHOUSE_LOCAL} -q "CREATE DATABASE d ENGINE = Memory;
    ATTACH TABLE d.t_bad (x String, \`lower(x)\` String)
    ENGINE = MergeTree ORDER BY lower(x) SETTINGS allow_suspicious_indices = 0; -- { serverError BAD_ARGUMENTS }"

${CLICKHOUSE_LOCAL} -q "CREATE DATABASE d ENGINE = Memory;
    ATTACH TABLE d.t_ok (x String, \`lower(x)\` String)
    ENGINE = MergeTree ORDER BY lower(x) SETTINGS allow_suspicious_indices = 1;
    SELECT count() FROM system.tables WHERE database = 'd' AND name = 't_ok'"
