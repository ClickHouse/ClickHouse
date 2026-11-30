#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# shellcheck source=05847_row_mask_typed_set_union_limits.inc
. "$CUR_DIR"/05847_row_mask_typed_set_union_limits.inc

run_case one_group 1 5000 65536 1 0
run_case zero_rows 1 0 65536 2 0
run_case single_raised 1 5000 65536 1 1 a
run_case single_low_bytes 1 5000 32784 1 0 a
