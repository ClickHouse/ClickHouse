#!/usr/bin/env bash
# Tags: zookeeper, no-object-storage, no-shared-merge-tree, no-replicated-database
# Tag zookeeper: the `checksums` node of a committed part is written into Keeper by hand.
# Tag no-object-storage: `checksums.txt` is read from the part directory on the local disk.
# Tag no-shared-merge-tree: the `replicas/<replica>/parts/<part>` layout is ReplicatedMergeTree's.
# Tag no-replicated-database: the replica path and the replica name are written literally.

# A committed part is one Keeper node with the compact header today, but with
# `use_minimalistic_part_header_in_zookeeper = 0` a replica used to write an empty
# `replicas/<replica>/parts/<part>` node plus two children, `columns` and `checksums`, and "part
# nodes written in the old format by earlier versions are still read"
# (docs/resources/changelogs/oss/2026.mdx, release 26.10, backward incompatible change).
# `MinimalisticDataPartChecksums::deserialize` (src/Storages/MergeTree/MergeTreeDataPartChecksum.cpp)
# accepts both encodings that child ever had: `checksums format version: 2` to `4` carry the whole
# file list, which is what `checksums.txt` holds, and version 5 carries only the totals, which is
# what `use_minimalistic_checksums_in_zookeeper` wrote.  CHECK TABLE compares that node with the
# local part, so an encoding that is read back correctly ends in `is_passed = 1`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress profile runs the server-side AST fuzzer for every query type, and a fuzzed rewrite of
# the part nodes of a replica leaves a table that no server can load.
CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_any_query 0"

# min_bytes_for_full_part_storage = 0 keeps the part in full storage, so `checksums.txt` and
# `columns.txt` are files on disk instead of entries inside `data.packed`.
$CLIENT -m -q "
CREATE TABLE tab (a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/tab', 'r1')
    ORDER BY a SETTINGS min_bytes_for_full_part_storage = 0;
INSERT INTO tab VALUES (1);
"

read -r PART PART_DIR <<<"$($CLIENT -q "
    SELECT name, path FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active")"
PARTS_PATH="$($CLIENT -q "
    SELECT replica_path FROM system.replicas WHERE database = currentDatabase() AND table = 'tab'")/parts"

# The node of the part holds `part header format version: 1\n` (30 bytes), the hash of
# `columns.txt` (16 bytes) and then the totals, which are also the body of a version 5 child.
HEADER=$($CLIENT -q "SELECT hex(value) FROM system.zookeeper WHERE path = '$PARTS_PATH' AND name = '$PART'")

hex_of() { od -An -v -tx1 "$1" | tr -d ' \n'; }

# Empty the node of the part and give it the two children of the old layout, in one transaction.
forge() {
    $CLIENT -q "INSERT INTO system.zookeeper (name, path, value) VALUES
        ('$PART', '$PARTS_PATH', ''),
        ('columns', '$PARTS_PATH/$PART', unhex('$(hex_of "$PART_DIR/columns.txt")')),
        ('checksums', '$PARTS_PATH/$PART', $1)"
}

accepted() { $CLIENT -q "CHECK TABLE tab SETTINGS check_query_single_value_result = 1"; }

# 1. The whole file list, byte for byte the `checksums.txt` of the part (format version 4).
forge "unhex('$(hex_of "$PART_DIR/checksums.txt")')"
echo "part node empty $($CLIENT -q "
    SELECT empty(value) FROM system.zookeeper WHERE path = '$PARTS_PATH' AND name = '$PART'")"
echo "children $($CLIENT -q "
    SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$PARTS_PATH/$PART'")"
echo "version 4 accepted $(accepted)"

# 2. Only the totals of the same part (format version 5).
forge "concat('checksums format version: 5\n', substring(unhex('$HEADER'), 47))"
echo "version 5 accepted $(accepted)"

$CLIENT -q "SELECT 'rows', count(), sum(a) FROM tab"

# SYNC removes the replica from Keeper at once, so the test can run again in the same database.
$CLIENT -q "DROP TABLE tab SYNC"
