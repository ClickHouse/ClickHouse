#!/usr/bin/env bash
# Tags: zookeeper, no-object-storage, no-replicated-database, no-shared-merge-tree
# Tag no-object-storage: compares inodes and copies parts on the local filesystem
# Tag no-replicated-database: FREEZE is not supported there, and the test uses explicit replica names
# Tag no-shared-merge-tree: works with local parts

# `FREEZE` of a part in packed storage must hardlink `data.packed`. It used to rewrite the archive only to leave out
# `metadata_version.txt`. Now the version stays in the archive, and `ATTACH` must ignore it: a snapshot is usually
# restored to a new table, and a part with a version from the future is never merged by `ReplicatedMergeTree`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP="${CLICKHOUSE_TEST_UNIQUE_NAME}"
SETTINGS="min_bytes_for_full_part_storage = '1Gi', always_use_copy_instead_of_hardlinks = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS src SYNC;
    DROP TABLE IF EXISTS dst_r1 SYNC;
    DROP TABLE IF EXISTS dst_r2 SYNC;
    DROP TABLE IF EXISTS dst_plain SYNC;

    CREATE TABLE src (id UInt64, s String, PROJECTION p (SELECT s, count() GROUP BY s)) ENGINE = MergeTree ORDER BY id SETTINGS $SETTINGS;
    -- The metadata version of the part becomes 2.
    ALTER TABLE src ADD COLUMN a UInt8;
    ALTER TABLE src ADD COLUMN b UInt8;
    INSERT INTO src SELECT number, toString(number % 10), 1, 2 FROM numbers(1000) SETTINGS async_insert = 0, max_insert_threads = 1;
    SELECT part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active;
"

SRC_PART=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active")

function freeze()
{
    $CLICKHOUSE_CLIENT -q "ALTER TABLE src FREEZE WITH NAME '$1' FORMAT JSONEachRow SETTINGS alter_partition_verbose_result = 1" \
        | $CLICKHOUSE_LOCAL --input-format JSONEachRow -q "SELECT part_backup_path FROM table"
}

FROZEN_1=$(freeze "${BACKUP}_1")
FROZEN_2=$(freeze "${BACKUP}_2")

echo "--- the archives are hardlinked"
for file in data.packed p.proj/data.packed; do
    for frozen in "$FROZEN_1" "$FROZEN_2"; do
        [[ "$SRC_PART/$file" -ef "$frozen/$file" ]] && echo "$file: hardlink" || echo "$file: copy"
    done
done
(cd "$FROZEN_1" && find . -type f | sort)

function detached_dir()
{
    echo "$($CLICKHOUSE_CLIENT -q "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = '$1'")detached"
}

echo "--- attach to a replicated table with a lower metadata version"
for replica in r1 r2; do
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE dst_$replica (id UInt64, s String, a UInt8, b UInt8, PROJECTION p (SELECT s, count() GROUP BY s))
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', '$replica') ORDER BY id SETTINGS $SETTINGS"
done
cp -R "$FROZEN_1" "$(detached_dir dst_r1)/all_1_1_0"
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE dst_r1 ATTACH PARTITION ID 'all';
    INSERT INTO dst_r1 VALUES (1000, 'x', 1, 2);
    SYSTEM SYNC REPLICA dst_r2;
    -- Would wait for an ALTER that never comes if the attached part had the version 2.
    OPTIMIZE TABLE dst_r2 FINAL SETTINGS alter_sync = 2, optimize_throw_if_noop = 1;
    SELECT count(), sum(id), sum(a), sum(b) FROM dst_r1;
    SELECT count(), sum(id), sum(a), sum(b) FROM dst_r2;
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst_r1' AND active;
    CHECK TABLE dst_r1 SETTINGS check_query_single_value_result = 1;
"

echo "--- attaching did not change the snapshot"
[[ "$SRC_PART/data.packed" -ef "$FROZEN_1/data.packed" ]] && echo "hardlink" || echo "copy"

echo "--- a snapshot placed directly to the directory of a table"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst_plain (id UInt64, s String, a UInt8, b UInt8, PROJECTION p (SELECT s, count() GROUP BY s)) ENGINE = MergeTree ORDER BY id SETTINGS $SETTINGS;
"
DST_DETACHED=$(detached_dir dst_plain)
$CLICKHOUSE_CLIENT -q "DETACH TABLE dst_plain"
cp -R "$FROZEN_1" "$DST_DETACHED/../all_1_1_0"
$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE dst_plain;
    SELECT count(), sum(id) FROM dst_plain;
    CHECK TABLE dst_plain SETTINGS check_query_single_value_result = 1;
    ALTER TABLE dst_plain DETACH PARTITION ID 'all';
"
ls "$DST_DETACHED/all_1_1_0"
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE dst_plain ATTACH PARTITION ID 'all';
    SELECT count(), sum(id) FROM dst_plain;
"

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE src UNFREEZE WITH NAME '${BACKUP}_1';
    ALTER TABLE src UNFREEZE WITH NAME '${BACKUP}_2';
"
echo "--- after UNFREEZE"
[[ -e "$FROZEN_1" || -e "$FROZEN_2" ]] && echo "the snapshot is left"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(id) FROM src;
    DROP TABLE src SYNC;
    DROP TABLE dst_r1 SYNC;
    DROP TABLE dst_r2 SYNC;
    DROP TABLE dst_plain SYNC;
"
