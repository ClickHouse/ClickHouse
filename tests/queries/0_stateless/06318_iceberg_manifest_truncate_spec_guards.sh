#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Iceberg engine needs Avro and Parquet, which the fasttest build lacks.

# Partition pruning resolves the `truncate[W]` fields of the partition spec that a manifest file carries in its own
# Avro header, and corrects the Int32 partition values that wrapped around when `W` does not divide 2^31
# (`getInt32TruncateWraparounds`, see the comment on `Int32TruncateWraparound` in ManifestFilesPruning.h). The spec is
# only a pruning hint. A field the correction cannot use -- a transform that does not parse, a width outside the range
# the Iceberg table spec gives `truncate[W]` (section "Partition Transforms": W is a positive int), or a source field
# that the schema the data file was written with does not have -- switches the hint off for that field and must never
# change the rows a query returns. ClickHouse never writes such a spec, so each arm writes its own table and then
# patches the spec in the header of its manifest, byte for byte (the Avro metadata map carries no offsets, no checksum).
#
# The arm `width_wraps_around` is the control: its spec stays valid, but its width 3 does not divide 2^31, so
# `icebergTruncate(3, -2147483648)` is -2147483649 and the manifest stores it in an int field as 2147483647. Its two
# answers for the Int32 minimum are returned only because the correction maps that stored value back; without the
# correction the file is pruned and those arrays are empty. Every arm filters on a column whose spec it did not patch:
# with an invalid width the partition key is still built from that width (ManifestFilesPruning.cpp:260), so a predicate
# on the patched column reports the invalid width instead of the rows -- see the evidence of this test's task.
#
# `spec_as_written` and `width_above_int32` are twins: both write `q` with the real width 1000000000, so the Int32
# minimum truncates to -3000000000 and the manifest stores it in an int field as 1294967296. The second one patches
# that width to 3000000000, which the upper guard rejects and for which the correction would be the very same pair
# 1294967296 -> -3000000000, matching the stored value of a real data file -- only its `exact` flag would be false,
# because a width above 2^30 cannot be written at all (ChunkPartitioner.cpp:142 throws NOT_IMPLEMENTED). The twin
# carries that correction and the patched arm has it suppressed, and both must answer alike: the correction rewrites
# a key field no predicate names, and an inexact one only sets `ambiguous_key` (ManifestFilesPruning.cpp:525-534),
# which keeps a file from being pruned and so can never add or drop a row.
#
# Pinned so that the patched spec is always read: one manifest for the whole insert (so the patch cannot miss a
# manifest), no metadata cache (so a later arm cannot read the manifest an earlier arm cached), and no manifest-list
# pruning (so the manifest is never skipped by its summary before its spec is parsed).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
# One table per arm. `arm` drops its own table with its last statement; the trap drops the rest on every other exit path.
ARMS="spec_as_written width_wraps_around width_zero width_above_int32 transform_unparseable source_outside_file_schema"
cleanup()
{
    local drops=""
    for t in ${ARMS}; do drops="${drops} DROP TABLE IF EXISTS ${t};"; done
    ${CLICKHOUSE_CLIENT} --query "${drops}"
    rm -rf "${LAKE}"
}
trap cleanup EXIT

# Replaces byte strings of the one manifest file, each exactly once and each by one of the same length.
patch_manifest_spec()
{
    python3 -c "
import glob, sys
paths = [p for p in glob.glob(sys.argv[1] + '/metadata/*.avro') if '/snap-' not in p]
assert len(paths) == 1, 'the insert did not write exactly one manifest file'
blob = open(paths[0], 'rb').read()
unescape = lambda s: s.encode('latin-1').decode('unicode_escape').encode('latin-1')
for old, new in zip(sys.argv[2::2], sys.argv[3::2]):
    old, new = unescape(old), unescape(new)
    assert len(old) == len(new), 'the patch changes the byte length of the manifest'
    assert blob.count(old) == 1, 'the patch does not match the manifest exactly once'
    blob = blob.replace(old, new)
open(paths[0], 'wb').write(blob)
" "$@"
}

# Row 3 sits in another partition of both fields. After the patch the arm reads the rows of a range over `p` with
# pruning on and off, then the row whose `p` is the Int32 minimum. `q` is the field the invalid-width arms patch, so no
# predicate names it; its width is 1000000000 for the twins above and 1073741824, which divides 2^31 and so records
# nothing, everywhere else.
arm()
{
    local name="$1" p_width="$2" q_width="$3"
    shift 3
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_insert_single_manifest_for_all_partitions=1 --query "
        CREATE TABLE ${name} (p Int32, q Int32, v Int32) ENGINE = IcebergLocal('${LAKE}/${name}', 'Parquet')
            PARTITION BY (icebergTruncate(${p_width}, p), icebergTruncate(${q_width}, q));
        INSERT INTO ${name} VALUES (-2147483648, -2147483648, 1), (-2147483641, 7, 2), (7, 7, 3);"
    if [ "$#" -gt 0 ]; then patch_manifest_spec "${LAKE}/${name}" "$@"; fi
    # `send_logs_level`: a spec field the pruner drops is logged as a warning, which this test expects.
    ${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --send_logs_level=error --query "
        SELECT '${name}',
            (SELECT groupArray(v) FROM (SELECT v FROM icebergLocal('${LAKE}/${name}') WHERE p <= -2147483641 ORDER BY v)
                SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
            (SELECT groupArray(v) FROM (SELECT v FROM icebergLocal('${LAKE}/${name}') WHERE p <= -2147483641 ORDER BY v)
                SETTINGS use_iceberg_partition_pruning = 0),
            (SELECT groupArray(v) FROM (SELECT v FROM icebergLocal('${LAKE}/${name}') WHERE p = -2147483648 ORDER BY v)
                SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0);
        DROP TABLE ${name};"
}

echo '--- v of p <= -2147483641 with pruning on and off, then v of p = -2147483648'
arm spec_as_written 8 1000000000
arm width_wraps_around 3 1073741824
arm width_zero 8 1073741824 '"source-id":2,"transform":"truncate[1073741824]"' '"source-id":2,"transform":"truncate[0000000000]"'
arm width_above_int32 8 1000000000 '"source-id":2,"transform":"truncate[1000000000]"' '"source-id":2,"transform":"truncate[3000000000]"'
arm transform_unparseable 8 1073741824 '"transform":"truncate[8]"' '"transform":"truncate[y]"'
# The manifest keeps its own schema under an id of its own, in which the source field of the first spec field is 9.
# The data files stay written with schema 0, which has no field 9.
arm source_outside_file_schema 8 1073741824 \
    '"source-id":1,"transform"' '"source-id":9,"transform"' \
    '"id" : 1,' '"id" : 9,' \
    '"schema-id" : 0,' '"schema-id" : 9,' \
    '\x12schema-id\x020' '\x12schema-id\x029'
