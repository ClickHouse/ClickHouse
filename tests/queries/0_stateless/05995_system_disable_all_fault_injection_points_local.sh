#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# Run all statements in one private process because failpoint state is process-wide.
timeout 30 ${CLICKHOUSE_LOCAL} --multiquery --query "
SYSTEM ENABLE FAILPOINT dummy_failpoint;
SYSTEM ENABLE FAILPOINT dummy_pausable_failpoint;

SELECT name, enabled FROM system.fail_points
WHERE name IN ('dummy_failpoint', 'dummy_pausable_failpoint') ORDER BY name;

SYSTEM DISABLE ALL FAILPOINTS;

SELECT name, enabled FROM system.fail_points
WHERE name IN ('dummy_failpoint', 'dummy_pausable_failpoint') ORDER BY name;

-- Idempotent: disabling nothing is not an error.
SYSTEM DISABLE ALL FAILPOINTS;
"
