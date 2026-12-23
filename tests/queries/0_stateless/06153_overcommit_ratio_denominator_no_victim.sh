#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Memory overcommit, user overcommit tracker. When the hard memory limit of the user is reached,
# the tracker compares the overcommit ratios of that user's queries to pick the one to stop.
# "If overcommit tracker can't choose query to stop, MEMORY_LIMIT_EXCEEDED exception is thrown"
# -- docs/concepts/features/configuration/settings/memory-overcommit.mdx.
# Here the denominator of the ratio is the largest UInt64, the smallest ratio a query can report,
# so the comparison never prefers it over the empty start value and no query is picked.
# clickhouse-local is used on purpose: the user memory tracker is private to this process, so the
# limit cannot disturb other tests sharing a server.

$CLICKHOUSE_LOCAL --query "
    SELECT number FROM numbers(2000000) GROUP BY number FORMAT Null
    SETTINGS memory_overcommit_ratio_denominator = 18446744073709551615,
             memory_usage_overcommit_max_wait_microseconds = 1000,
             max_memory_usage_for_user = 1000000,
             max_memory_usage = 0,
             max_bytes_before_external_group_by = 0,
             max_bytes_ratio_before_external_group_by = 0
" 2>&1 | grep -o -F 'MEMORY_LIMIT_EXCEEDED' | head -n 1
