#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# Tag no-replicated-database: plain rewritable should not be shared between replicas

# A readonly table over the directory of a live table may list `tmp_mutation_N.txt` that the live table writes before
# renaming it to `mutation_N.txt`. The readonly table must not try to remove it, and must load.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS writer SYNC"

disk_path="${CLICKHOUSE_DISKS_FILES}/06417/${CLICKHOUSE_DATABASE}/"
# `metadata_snapshot_enabled = 0`: the readonly disk lists the directory, so it sees the entry copied below.

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (key UInt64, value UInt64) ORDER BY key
SETTINGS table_disk = true,
  disk = disk(
      name = 06417_writer_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_enabled = 0,
      path = '${disk_path}')
"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES (1, 0)"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE writer UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 0"

# The name the live table's entry has between writing it and renaming it.
cp "${disk_path}"__root/mutation_*.txt "${disk_path}__root/tmp_mutation_999.txt"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader (key UInt64, value UInt64) ORDER BY key
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = 06417_reader_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_enabled = 0,
      path = '${disk_path}')
"

${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
rm "${disk_path}__root/tmp_mutation_999.txt"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
