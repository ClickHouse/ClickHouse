#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 "$CUR_DIR"/06314_native_client_zero_version_distributed.python

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The `Select` sent to `127.0.0.2` returned the row and carries this server's version and the client's revision.
$CLICKHOUSE_CLIENT -q "
    WITH splitByChar('.', version()) AS v
    SELECT
        max(result_rows),
        countIf((client_version_major, client_version_minor, client_version_patch, client_revision)
            != (toUInt64(v[1]), toUInt64(v[2]), toUInt64(v[3]), 54401))
    FROM system.query_log
    WHERE log_comment = currentDatabase()
      AND is_initial_query = 0
      AND query_kind = 'Select'
      AND type = 'QueryFinish'
"
