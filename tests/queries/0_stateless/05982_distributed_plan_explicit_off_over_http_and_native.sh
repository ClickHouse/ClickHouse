#!/usr/bin/env bash
# Tags: no-old-analyzer
# no-old-analyzer: make_distributed_plan requires the analyzer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An explicit `make_distributed_plan = 0` that equals the server's value still counts as set when it
# arrives as an HTTP parameter or as a setting of the native protocol: it conflicts with a
# `distributed_plan_workers_num` that wants a distributed plan, as it does in a `SETTINGS` clause.
QUERY="SELECT getSetting('make_distributed_plan')"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&make_distributed_plan=0&distributed_plan_workers_num=3&distributed_plan_execute_locally=1" -d "${QUERY}" 2>&1 | grep -o -m1 "INVALID_SETTING_VALUE"
${CLICKHOUSE_CLIENT} --make_distributed_plan 0 --distributed_plan_workers_num 3 --distributed_plan_execute_locally 1 -q "${QUERY}" 2>&1 | grep -o -m1 "INVALID_SETTING_VALUE"
