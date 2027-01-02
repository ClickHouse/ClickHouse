#!/usr/bin/env bash
# Tags: no-parallel, no-object-storage, no-replicated-database, no-shared-merge-tree, no-fasttest, no-random-detach
# Tag no-parallel: the failpoint is server-global; a concurrent refresh that hits it rolls back that table's part.
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-random-detach: the table `reader` sees the parts that `writer` adds to the shared disk only after `SYSTEM
#   RESTART DISK`, and a reattached `reader` loads them at once

# A failed commit of a part found by the refresh of a read-only table must fail only that refresh:
# it must not leave the refreshing thread blocked on the table's parts lock.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

READER_DISK="05899_reader_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS writer SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS reader SYNC"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (s String) ORDER BY ()
SETTINGS table_disk = true,
  disk = disk(
      name = 05899_writer_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${CLICKHOUSE_DISKS_FILES}/05899/${CLICKHOUSE_DATABASE}/')
"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer"

# No refresh_parts_interval: SYSTEM RESTART DISK is the only refresh of this table.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader (s String) ORDER BY ()
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = ${READER_DISK},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${CLICKHOUSE_DISKS_FILES}/05899/${CLICKHOUSE_DATABASE}/')
"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('a')"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK ${READER_DISK}"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('b')"
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT merge_tree_refresh_parts_commit_throw_once"

error=$(timeout 60 ${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK ${READER_DISK}" 2>&1)
rc=$?
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_tree_refresh_parts_commit_throw_once"
if [ "$rc" -eq 124 ]; then
    echo "SYSTEM RESTART DISK hung"
    exit 0
fi
echo "$error" | grep -o -m1 FAULT_INJECTED
# The rollback completed: the part whose commit failed is not left PreActive.
timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'reader' AND _state = 'PreActive'"

timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'reader'"
timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'reader' AND active"
timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader WHERE s = 'a'"

# The next refresh is not blocked and loads a newer part.
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('c')"
timeout 60 ${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK ${READER_DISK}"
timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader WHERE s = 'c'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
