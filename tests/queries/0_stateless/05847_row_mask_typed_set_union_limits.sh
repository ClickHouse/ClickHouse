#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# shellcheck source=05847_row_mask_typed_set_union_limits.inc
. "$CUR_DIR"/05847_row_mask_typed_set_union_limits.inc

run_case off 0 5000 65536 2 0
run_case default_rows 1 4096 65536 2 0
run_case raised_rows 1 5000 65536 2 1
run_case low_bytes 1 5000 1024 2 0
