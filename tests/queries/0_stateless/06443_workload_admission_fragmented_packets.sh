#!/usr/bin/env bash
# Tags: no-parallel
# - no-parallel: the `QUERY` resource is server-wide

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 "$CUR_DIR"/06443_workload_admission_fragmented_packets.python
