#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs a failpoint.

# A `MergeTree` table that fails to start up is destroyed, so it must not leave a running merge or mutation behind.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

# The mutation is not always queued before the injected failure, so there are several attempts.
attempt="
    SYSTEM ENABLE FAILPOINT mt_background_jobs_assignee_throw_after_task_created;
    ATTACH DATABASE d; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    SELECT 'left behind', count() FROM system.merges WHERE database = 'd';
"

# A private instance, so the failpoint cannot fire in other tests.
${CLICKHOUSE_LOCAL} --path "${work_dir}/db" --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (x UInt64) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO d.t VALUES (0);
    SYSTEM STOP MERGES d.t;
    ALTER TABLE d.t UPDATE x = x + 1 + sleepEachRow(0.5) WHERE 1 SETTINGS mutations_sync = 0;
    SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = 'd' AND NOT is_done;
    DETACH DATABASE d;
    ${attempt} ${attempt} ${attempt} ${attempt} ${attempt}
    ATTACH DATABASE d;
    ALTER TABLE d.t UPDATE x = x + 10 WHERE 1 SETTINGS mutations_sync = 1;
    SELECT 'x', x FROM d.t;
    DROP DATABASE d SYNC;
"

rm -rf "${work_dir}"
