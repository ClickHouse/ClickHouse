#!/usr/bin/env bash
# Fail point state is process global and each clickhouse-local invocation owns its own, so arming
# one here cannot reach a concurrent test: no no-parallel tag is needed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOCAL_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/06321_prewarm_error_XXXXXX")
trap 'rm -rf "${LOCAL_DIR}"' EXIT

# A failed mark cache prewarm at table load is logged and the table loads with a cold cache,
# while an explicit SYSTEM PREWARM MARK CACHE still reports the error.
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --send_logs_level=fatal --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS prewarm_mark_cache = 1;
    INSERT INTO d.t SELECT number, number FROM numbers(1000);
    DETACH TABLE d.t;
    SYSTEM CLEAR MARK CACHE;
    SYSTEM ENABLE FAILPOINT merge_tree_marks_load_throw;
    ATTACH TABLE d.t;
    EXISTS TABLE d.t;
    SYSTEM PREWARM MARK CACHE d.t; -- { serverError FAULT_INJECTED }
    SYSTEM DISABLE FAILPOINT merge_tree_marks_load_throw;
    SELECT sum(v) FROM d.t;
"
