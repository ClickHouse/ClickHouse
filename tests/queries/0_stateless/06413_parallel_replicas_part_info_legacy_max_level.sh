#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT_BINARY="$CLICKHOUSE_CLIENT_BINARY" python3 "$CUR_DIR"/06413_parallel_replicas_part_info_legacy_max_level.python
