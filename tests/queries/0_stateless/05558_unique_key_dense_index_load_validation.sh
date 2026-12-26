#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the dense index needs RocksDB, and the SST under test has to live on an object storage disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ensureValidDenseIndex` decides at load time whether a UNIQUE KEY part is trusted, rebuilt or
# rejected (UniqueKeyDenseIndexOps.cpp). Its promise is that a part never activates without a
# dense index that opens, and that the index is only deleted or rebuilt where that is safe:
#   * an SST that cannot be read at all may be healthy and momentarily unreachable, so it is kept
#     and the load fails with a code the caller re-raises, for a retry to recover;
#   * a part that carries no SST at all is rebuilt - unless the storage is readonly, where the
#     rebuild is impossible and the load fails closed instead;
#   * a rebuild that cannot produce an index detaches the part as broken instead of activating it;
#   * an index with another number of entries than the part has rows is rebuilt;
#   * a rebuild reads the whole part, whatever parallel replicas settings the profile has;
#   * a damaged data block is not detected at load: the INSERT that reads it fails, so no duplicate gets in.
# A part with no SST entry is the case MergeTreeData.cpp:3737 names: a UNIQUE KEY that arrived after
# the part was written. The test is one private `clickhouse-local` database, so the planted state
# belongs to the test alone and the coordination service runs inside the process.
# Each part is indexed on its own, so two parts can hold the same key live; their merge then fails
# with CORRUPTED_DATA instead of indexing the key twice (`repeated_across_parts`).

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work}"
mkdir -p "${work}"

cat > "${work}/cfg.xml" <<EOF
<clickhouse>
    <custom_local_disks_base_directory>${work}/</custom_local_disks_base_directory>
    <zookeeper><implementation>testkeeper</implementation></zookeeper>
</clickhouse>
EOF

run() {
    ${CLICKHOUSE_LOCAL} --config-file="${work}/cfg.xml" --path "${work}/db" --enable_unique_key 1 \
        --query "$1" "${@:2}" < /dev/null
}

# The load failures are asserted by their error code name only: no message text, part name or size.
# A failing load is always the last statement of its instance, so the lines above it are unaffected.
failure_code() { grep -c -o -m1 'UNIQUE_KEY_DENSE_INDEX_UNREADABLE' "${work}/err"; }

# Give a table the UNIQUE KEY its part was written without, keeping the identity of the table and so
# its data directory. `$2` is the whole table definition after the name.
add_unique_key() {
    local sql="${work}/db/metadata/uk/$1.sql"
    local uuid
    uuid=$(sed -n "s/^ATTACH TABLE _ UUID '\(.*\)'$/\1/p" "${sql}")
    echo "ATTACH TABLE _ UUID '${uuid}' $2" > "${sql}"
}

run "
CREATE DATABASE uk ENGINE = Atomic;
-- A local_blob_storage disk keeps the SST in a blob of its own, which the test can take away while
-- the metadata keeps the name and the size \`checkConsistencyBase\` checks before the validation.
CREATE TABLE uk.transient (a Int32, v String) ENGINE = MergeTree ORDER BY a UNIQUE KEY (a)
SETTINGS min_bytes_for_wide_part = 0, disk = disk(
    name = d_uk,
    type = object_storage,
    object_storage_type = local_blob_storage,
    metadata_type = local,
    metadata_path = '${work}/meta/',
    path = '${work}/blobs/');
INSERT INTO uk.transient VALUES (1, 'x'), (2, 'y');
SELECT 'transient rows', count() FROM uk.transient;
-- The parts below are written before their table has a UNIQUE KEY, so they carry no SST entry.
CREATE TABLE uk.readonly (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO uk.readonly VALUES (1), (2);
CREATE TABLE uk.missing_col (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO uk.missing_col VALUES (1), (2);
CREATE TABLE uk.duplicate_uk (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO uk.duplicate_uk VALUES (1), (1);
CREATE TABLE uk.repeated_across_parts (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS merge_selector_algorithm = 'Manual';
INSERT INTO uk.repeated_across_parts VALUES (1), (2);
INSERT INTO uk.repeated_across_parts VALUES (1);
CREATE TABLE uk.replica (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO uk.replica VALUES (1), (2);
CREATE TABLE uk.damaged_data (k String) ENGINE = MergeTree ORDER BY k;
INSERT INTO uk.damaged_data SELECT toString(number) FROM numbers(1000);
CREATE TABLE uk.stale (k String) ENGINE = MergeTree ORDER BY k;
INSERT INTO uk.stale VALUES ('a'), ('b');
-- One-row parts with keys of 1 to 30 bytes: one of their indexes has the size of the two-row index above.
CREATE TABLE uk.stale_source (k String) ENGINE = MergeTree PARTITION BY length(k) ORDER BY k;
INSERT INTO uk.stale_source SELECT substring(hex(SHA512('x')), 1, number + 1) FROM numbers(30);
-- The blob name is random, so it goes to a file instead of the asserted output.
SELECT remote_path FROM system.remote_data_paths
WHERE disk_name = 'd_uk' AND local_path LIKE '%unique_key_index.sst'
INTO OUTFILE '${work}/blob' FORMAT TSVRaw;
"
blob=$(cat "${work}/blob")

# An unreadable SST: the load fails with the distinguished code and leaves the file alone, so the
# part is neither detached nor rebuilt and comes back whole once the blob is reachable again.
mv "${blob}" "${work}/sst_away"
run "SELECT count() FROM uk.transient" 2> "${work}/err"
echo -n 'transient load fails '
failure_code
mv "${work}/sst_away" "${blob}"

# No SST and no way to write one: the part must not activate unprobeable, so the load fails closed.
add_unique_key readonly \
    "(\`a\` Int32) ENGINE = MergeTree ORDER BY a UNIQUE KEY (a) SETTINGS table_readonly = 1"
# A UK column the part does not have: the rebuild cannot index it, so the part is detached as broken.
add_unique_key missing_col \
    "(\`a\` Int32, \`c\` Int32) ENGINE = MergeTree ORDER BY a UNIQUE KEY (c)"
# A part that already repeats a key cannot be indexed at all - the dense index maps one row per key.
# The rebuild throws from inside its own try block, and the part is detached as broken, not activated.
add_unique_key duplicate_uk \
    "(\`a\` Int32) ENGINE = MergeTree ORDER BY a UNIQUE KEY (a)"
# Each part is indexed on its own, so two parts can both hold key 1 live; their merge must refuse to index both.
add_unique_key repeated_across_parts \
    "(\`a\` Int32) ENGINE = MergeTree ORDER BY a UNIQUE KEY (a) SETTINGS merge_selector_algorithm = 'Manual'"
add_unique_key damaged_data "(\`k\` String) ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)"
add_unique_key stale "(\`k\` String) ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)"
add_unique_key stale_source "(\`k\` String) ENGINE = MergeTree PARTITION BY length(k) ORDER BY k UNIQUE KEY (k)"

# Tables are loaded on first use, so the cases above are independent inside one instance.
run "
SELECT 'transient rows after retry', sum(rows) FROM system.parts
WHERE database = 'uk' AND table = 'transient' AND active;
SELECT 'transient detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 'transient';
-- Its part records the transaction of the first instance, whose IDs each instance's fresh coordination
-- service hands out again; loaded beside the merge below, it would meet that merge's transaction.
DROP TABLE uk.transient SYNC;

SELECT 'missing column rows', count() FROM uk.missing_col;
SELECT 'missing column detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 'missing_col';

SELECT 'duplicate key rows', count() FROM uk.duplicate_uk;
SELECT 'duplicate key detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 'duplicate_uk';

-- The load builds their indexes.
SELECT count() FROM uk.damaged_data FORMAT Null;
SELECT count() FROM uk.stale FORMAT Null;
SELECT count() FROM uk.stale_source FORMAT Null;

SELECT count() FROM uk.readonly;
" 2> "${work}/err"
echo -n 'readonly load fails '
failure_code

# Every instance loads all tables, so the key is added right before the one that must rebuild the index.
add_unique_key replica "(\`a\` Int32) ENGINE = MergeTree ORDER BY a UNIQUE KEY (a)"
# With these settings a query reads nothing from this table, so the rows are taken from `system.parts`.
run "
SELECT 'second replica rows', sum(rows) FROM system.parts WHERE database = 'uk' AND table = 'replica' AND active;
SELECT 'second replica detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 'replica';
" --enable_parallel_replicas 1 --max_parallel_replicas 2 --parallel_replicas_mode sampling_key \
    --parallel_replicas_count 2 --parallel_replica_offset 1

run "OPTIMIZE TABLE uk.repeated_across_parts FINAL" 2> "${work}/err"
echo -n 'repeated key merge fails '
grep -c -o -m1 'CORRUPTED_DATA' "${work}/err"

table_dir() {
    local uuid
    uuid=$(sed -n "s/^ATTACH TABLE _ UUID '\([^']*\)'.*/\1/p" "${work}/db/metadata/uk/$1.sql")
    echo "${work}"/db/store/*/"${uuid}"
}
# Both changes keep the size of the file. The first data block starts at offset 0 and holds key '0'.
printf 'XXXXXXXXXXXXXXXX' | dd of="$(table_dir damaged_data)/all_1_1_0/unique_key_index.sst" bs=1 seek=100 conv=notrunc status=none
stale_sst="$(table_dir stale)/all_1_1_0/unique_key_index.sst"
cp "$(find "$(table_dir stale_source)" -name unique_key_index.sst -size "$(stat -c%s "${stale_sst}")c" | head -n1)" "${stale_sst}"
run "
INSERT INTO uk.damaged_data VALUES ('0');
SELECT 'damaged data block rows', count() FROM uk.damaged_data;
INSERT INTO uk.stale VALUES ('b');
SELECT 'stale index rows', count() FROM uk.stale;
SELECT 'indexes rebuilt', sum(value) FROM system.events WHERE event = 'UniqueKeyLoadTimeSSTRebuildCount';
" --ignore-error 2> "${work}/err"
echo -n 'insert into a damaged data block fails '
grep -c 'block checksum mismatch' "${work}/err"

rm -rf "${work}"
