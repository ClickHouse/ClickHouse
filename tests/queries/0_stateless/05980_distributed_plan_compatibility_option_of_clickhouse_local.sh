#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A value that `--compatibility` derives for `make_distributed_plan` is not one the user set, so it
# does not conflict with a `distributed_plan_workers_num` that wants a distributed plan.
${CLICKHOUSE_LOCAL} --compatibility 25.4 -q "SELECT getSetting('make_distributed_plan') SETTINGS distributed_plan_workers_num = 3, distributed_plan_execute_locally = 1"
