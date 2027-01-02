#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The format that the client resolves for the result is not a setting of the query with `--server-side-formatting`:
# the query sees the same settings as without it.

for flag in "" "--server-side-formatting"; do
    $CLICKHOUSE_CLIENT $flag --query "SELECT empty(getSetting('output_format')) FORMAT TSV"
    $CLICKHOUSE_CLIENT $flag --query "SELECT getSetting('output_format') AS f FORMAT JSONEachRow SETTINGS output_format = 'JSONEachRow'"
done
