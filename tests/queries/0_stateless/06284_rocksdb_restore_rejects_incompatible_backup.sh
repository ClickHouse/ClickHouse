#!/usr/bin/env bash
# Tags: no-fasttest, use-rocksdb
# Tag no-fasttest: the EmbeddedRocksDB engine is not enabled in the fasttest build (ENABLE_LIBRARIES=0).
# Tag use-rocksdb: every table here is an EmbeddedRocksDB table.

# A RESTORE into an EmbeddedRocksDB table replays raw serialized (key, value) bytes, so
# StorageEmbeddedRocksDB::restoreDataFromBackup() first rejects a backup the target table cannot
# decode, and then elects one owner per shared rocksdb_dir. The contract is stated in
# docs/en/engines/table-engines/integrations/embedded-rocksdb.md (ttl, the explicit rocksdb_dir and
# its read_only form) and in the function's own comments, src/Storages/RocksDB/
# StorageEmbeddedRocksDB.cpp lines 818-823, 839-843, 860-864 and 909-913:
#   * the stored value bytes are ttl-format-dependent, so restore requires a matching ttl;
#   * they are decoded with the target table's physical-column layout, so restore requires an
#     identical layout;
#   * one writable table plus any number of read_only tables may share one rocksdb_dir. The writable
#     table is the elected owner and replays for the whole group, so a read_only sibling restores no
#     data itself. An all-read_only group has no writable owner, and a read_only table replaying its
#     own row-carrying backup is rejected instead of failing inside RocksDB.
# Only the compatible single-table round trip is covered elsewhere (04401_rocksdb_backup_restore).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A backup destination and a directory under user_files are global names, and the flaky check runs
# many copies of one test at once, so they carry the pid as well: two live copies never share one.
# The unique name alone is stable across runs, and a backup may not be written twice to one
# destination.
NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
DIR="${CLICKHOUSE_USER_FILES_UNIQUE}_$$"
rm -rf "${DIR:?}"

# A statement that must succeed, reported rather than trusted: a setup that silently failed would
# leave a later count at 0, which a rejection arm would read as its own pass. The arguments after
# the statement are options of the client.
ok() {
    local out query=$1
    shift
    out=$(${CLICKHOUSE_CLIENT} "$@" -q "$query" 2>&1) && [ -z "$out" ] || echo "FAILED (unexpected): $query -> $out"
}
# A statement that must be rejected. The error code name is printed, and so is anything else, so
# neither a success nor a different error can pass as this rejection.
rejected() {
    local out
    if out=$(${CLICKHOUSE_CLIENT} -q "$1" 2>&1); then
        echo "SUCCEEDED (unexpected)"
    elif [[ "$out" == *"(CANNOT_RESTORE_TABLE)"* ]]; then
        echo "CANNOT_RESTORE_TABLE"
    else
        echo "OTHER ERROR (unexpected): $out"
    fi
}
# A top-level DROP of a table that stores data on disk is ignored with the probability the stress
# runner puts in ignore_drop_queries_probability, and still reports success. Every drop here has to
# have happened: the statement after it needs the name free.
drop() { ok "DROP TABLE $1 SYNC SETTINGS ignore_drop_queries_probability = 0"; }
# An exact, freshly computed row count: optimize_trivial_approximate_count_query (randomizer) makes
# count() the RocksDB key estimate, which still counts the row the DELETE below removes, and
# use_query_cache (stress runner) would serve the count after the restore from the cached result of
# the identical count before it, which no restore invalidates.
rows() { ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $1 SETTINGS optimize_trivial_approximate_count_query = 0, use_query_cache = 0"; }

echo "--- a ttl = 60 backup is rejected by a ttl = 0 target, before any byte is replayed ---"
ok "CREATE TABLE ttl_src (k UInt64, v String) ENGINE = EmbeddedRocksDB(60) PRIMARY KEY k"
ok "INSERT INTO ttl_src VALUES (1, 'a'), (2, 'b'), (3, 'c')"
ok "BACKUP TABLE ttl_src TO Disk('backups', '${NAME}_ttl') FORMAT Null"
# RESTORE ... AS <other table> with allow_different_table_def is the documented way to restore into a
# differently-defined table; it skips RestorerFromBackup's create-query check, so this ttl guard is
# the only thing between the ttl = 60 value bytes and a ttl = 0 table.
ok "CREATE TABLE ttl_dst (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k"
rejected "RESTORE TABLE ttl_src AS ttl_dst FROM Disk('backups', '${NAME}_ttl') SETTINGS allow_different_table_def = 1 FORMAT Null"
rows ttl_dst
drop ttl_src; drop ttl_dst

echo "--- a same-ttl backup whose value column has another type is rejected as well ---"
ok "CREATE TABLE layout_src (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k"
ok "INSERT INTO layout_src VALUES (1, 'a'), (2, 'b'), (3, 'c')"
ok "BACKUP TABLE layout_src TO Disk('backups', '${NAME}_layout') FORMAT Null"
ok "CREATE TABLE layout_dst (k UInt64, v UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY k"
rejected "RESTORE TABLE layout_src AS layout_dst FROM Disk('backups', '${NAME}_layout') SETTINGS allow_different_table_def = 1 FORMAT Null"
rows layout_dst
drop layout_src; drop layout_dst

# One writable and one read_only table over one explicit rocksdb_dir.
# ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which clones a CREATE
# TABLE under a `__fuzz_N` name and never drops the clone. A read_only clone keeps the rocksdb_dir that
# this test removes at its end, so the server cannot attach it at the next start.
ok "CREATE TABLE shared_rw (k UInt64, v String) ENGINE = EmbeddedRocksDB(0, '${DIR}', 0) PRIMARY KEY k" --ast_fuzzer_runs 0
ok "INSERT INTO shared_rw VALUES (1, 'a'), (2, 'b'), (3, 'c')"
ok "CREATE TABLE shared_ro (k UInt64, v String) ENGINE = EmbeddedRocksDB(0, '${DIR}', 1) PRIMARY KEY k" --ast_fuzzer_runs 0
echo "--- the read_only table serves the shared directory, so its backup carries rows ---"
rows shared_ro

ok "BACKUP TABLE shared_rw, TABLE shared_ro TO Disk('backups', '${NAME}_pair') FORMAT Null"
# A row is deleted after the backup, so the restored count cannot come from the directory that the
# drop below leaves behind: 3 rows prove the backup was replayed over the 2 rows still there.
ok "ALTER TABLE shared_rw DELETE WHERE k = 2 SETTINGS mutations_sync = 2"
echo "--- rows left in the shared directory after the backup ---"
rows shared_rw
drop shared_ro
drop shared_rw

echo "--- the pair restores: the writable owner replays once and the read_only sibling serves it ---"
# allow_non_empty_tables because dropping the tables does not remove an explicit rocksdb_dir, so the
# writable table comes back holding the 2 rows above.
ok "RESTORE TABLE shared_rw, TABLE shared_ro FROM Disk('backups', '${NAME}_pair') SETTINGS allow_non_empty_tables = 1 FORMAT Null"
rows shared_rw
${CLICKHOUSE_CLIENT} -q "SELECT k, v FROM shared_ro ORDER BY k"

echo "--- the same read_only table restored alone: no writable owner, so its rows are rejected ---"
# Only the tables named in a BACKUP / RESTORE form the group, so this backup and this restore see a
# single read_only table and no writable owner to replay for it. allow_non_empty_tables disarms the
# other rejection restoreDataOwner() can raise with this code: the explicit directory still holds the
# 3 rows above, so without it a restore that reached the non-empty-table guard would be rejected with
# the same CANNOT_RESTORE_TABLE and the assertion would not single out the read_only rejection.
ok "BACKUP TABLE shared_ro TO Disk('backups', '${NAME}_ro') FORMAT Null"
drop shared_ro
rejected "RESTORE TABLE shared_ro FROM Disk('backups', '${NAME}_ro') SETTINGS allow_non_empty_tables = 1 FORMAT Null"

# A failed data restore leaves the table it created, so both names are dropped before the directory
# goes: a read_only definition whose rocksdb_dir is gone cannot be attached any more.
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS shared_ro SYNC SETTINGS ignore_drop_queries_probability = 0"
drop shared_rw
rm -rf "${DIR:?}"
