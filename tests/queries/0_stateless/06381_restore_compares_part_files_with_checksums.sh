#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the encrypted disk needs SSL.

# RESTORE compares the files of each restored part with the part's own `checksums.txt` before the part is loaded.
# The files of the backups below are damaged in place, keeping their sizes; each backup restores before the damage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup"
    --storage_configuration.disks.obj.type=local_blob_storage --storage_configuration.disks.obj.path="${dir}/obj/"
    --storage_configuration.disks.aux.type=local --storage_configuration.disks.aux.path="${dir}/aux/"
    --storage_configuration.disks.enc.type=encrypted --storage_configuration.disks.enc.disk=aux
    --storage_configuration.disks.enc.path=enc/ --storage_configuration.disks.enc.key=1234567812345678)

# Rewrites a file with an expression of its bytes `raw_blob` that keeps its size.
function rewrite()
{
    $CLICKHOUSE_LOCAL --param_file="$1" --param_copy="${dir}/copy" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB') SELECT $2 FROM file({file:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({file:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
}

# Damages the value 'MARKER' in the file of the part in backup $1 whose path matches `grep ${@:2}`.
function damage_marker()
{
    local file
    file=$(grep -rl --include='*.bin' --include='data.packed' MARKER "${dir}/backup/$1/data/default/$1/all_1_1_0" | grep "${@:2}")
    rewrite "${file}" "replaceOne(raw_blob, 'MARKER', 'MARKEX')"
}

common="index_granularity = 2, compress_marks = 0, min_bytes_for_full_part_storage = 0, min_bytes_for_full_part_storage_on_object_storage = 0"
$CLICKHOUSE_LOCAL -q "
    CREATE TABLE compact_sync (x UInt64) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, fsync_after_insert = 1, min_bytes_for_wide_part = '1G', write_marks_for_substreams_in_compact_parts = 1;
    CREATE TABLE wide_sync (x UInt64) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, fsync_after_insert = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    CREATE TABLE marker_sync (x UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, fsync_after_insert = 1, min_bytes_for_wide_part = '1G';
    CREATE TABLE marker_native (x UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, fsync_after_insert = 0, min_bytes_for_wide_part = '1G';
    CREATE TABLE packed_native (x UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, fsync_after_insert = 0, min_bytes_for_wide_part = '1G', min_bytes_for_full_part_storage = '1G';
    CREATE TABLE obj_packed (x UInt64, s String CODEC(NONE), PROJECTION p (SELECT x, s ORDER BY x)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, disk = 'obj', min_bytes_for_wide_part = '1G', min_bytes_for_full_part_storage = '1G';
    CREATE TABLE obj_full (x UInt64, s String CODEC(NONE), PROJECTION p (SELECT x, s ORDER BY x)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, disk = 'obj', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    CREATE TABLE enc (x UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY x
    SETTINGS $common, disk = 'enc', min_bytes_for_wide_part = '1G';

    INSERT INTO compact_sync SELECT number FROM numbers(5);
    INSERT INTO wide_sync SELECT number FROM numbers(5);
    INSERT INTO marker_sync SELECT number, 'MARKER' FROM numbers(5);
    INSERT INTO marker_native SELECT number, 'MARKER' FROM numbers(5);
    INSERT INTO packed_native SELECT number, 'MARKER' FROM numbers(5);
    INSERT INTO obj_packed SELECT number, 'MARKER' FROM numbers(5);
    INSERT INTO obj_full SELECT number, 'MARKER' FROM numbers(5);
    INSERT INTO enc SELECT number, 'MARKER' FROM numbers(5);
    SELECT table, part_type, part_storage_type, disk_name FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table;

    BACKUP TABLE compact_sync TO File('${dir}/backup/compact_sync/') FORMAT Null;
    BACKUP TABLE wide_sync TO File('${dir}/backup/wide_sync/') FORMAT Null;
    BACKUP TABLE marker_sync TO File('${dir}/backup/marker_sync/') FORMAT Null;
    BACKUP TABLE marker_native TO File('${dir}/backup/marker_native/') FORMAT Null;
    BACKUP TABLE packed_native TO File('${dir}/backup/packed_native/') FORMAT Null;
    BACKUP TABLE obj_packed TO File('${dir}/backup/obj_packed/') FORMAT Null;
    BACKUP TABLE obj_packed AS obj_packed_proj TO File('${dir}/backup/obj_packed_proj/') FORMAT Null;
    BACKUP TABLE obj_packed AS obj_packed_overlap TO File('${dir}/backup/obj_packed_overlap/') FORMAT Null;
    BACKUP TABLE obj_full TO File('${dir}/backup/obj_full/') FORMAT Null;
    BACKUP TABLE obj_full AS obj_full_proj TO File('${dir}/backup/obj_full_proj/') FORMAT Null;
    BACKUP TABLE enc TO File('${dir}/backup/enc/') FORMAT Null;
    BACKUP TABLE enc AS enc_plain TO File('${dir}/backup/enc_plain/') SETTINGS decrypt_files_from_encrypted_disks = 1 FORMAT Null;
    " "${local_args[@]}"

function restore_all()
{
    $CLICKHOUSE_LOCAL -q "
        RESTORE TABLE compact_sync AS r_compact_sync_$2 FROM File('${dir}/backup/compact_sync/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE wide_sync AS r_wide_sync_$2 FROM File('${dir}/backup/wide_sync/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE marker_sync AS r_marker_sync_$2 FROM File('${dir}/backup/marker_sync/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE marker_native AS r_marker_native_$2 FROM File('${dir}/backup/marker_native/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE packed_native AS r_packed_native_$2 FROM File('${dir}/backup/packed_native/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE obj_packed AS r_obj_packed_$2 FROM File('${dir}/backup/obj_packed/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE obj_packed_proj AS r_obj_packed_proj_$2 FROM File('${dir}/backup/obj_packed_proj/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE obj_packed_overlap AS r_obj_packed_overlap_$2 FROM File('${dir}/backup/obj_packed_overlap/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE obj_full AS r_obj_full_$2 FROM File('${dir}/backup/obj_full/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE obj_full_proj AS r_obj_full_proj_$2 FROM File('${dir}/backup/obj_full_proj/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE enc AS r_enc_$2 FROM File('${dir}/backup/enc/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        RESTORE TABLE enc_plain AS r_enc_plain_$2 FROM File('${dir}/backup/enc_plain/') SETTINGS check_parts_by_reading_back = $1 FORMAT Null;
        SELECT 'restored', count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active AND table LIKE 'r\\_%\\_$2';
        " "${local_args[@]}"
}

echo "untouched backups"
restore_all 0 untouched_default
restore_all 1 untouched_read_back

# A granule with 0 rows that is not the last one: the marks loaders would raise "Cannot append mark after final".
# A mark of a part with one column (x UInt64) is 16 bytes of offsets followed by 8 bytes of rows.
zero_rows="concat(substring(raw_blob, 1, 16), repeat(char(0), 8), substring(raw_blob, 25))"
rewrite "$(ls "${dir}"/backup/compact_sync/data/default/compact_sync/all_1_1_0/*.mrk4)" "$zero_rows"
rewrite "$(ls "${dir}"/backup/wide_sync/data/default/wide_sync/all_1_1_0/*.mrk2)" "$zero_rows"
damage_marker marker_sync -v '\.proj/'
damage_marker marker_native -v '\.proj/'
damage_marker packed_native -v '\.proj/'
damage_marker obj_packed -v '\.proj/'
damage_marker obj_packed_proj '\.proj/'
# The index of data.packed holds each member's name followed by its 8-byte offset: data.bin at offset 0 overlaps the index.
zero_offset="concat(substring(raw_blob, 1, position(raw_blob, 'data.bin') + 7), repeat(char(0), 8), substring(raw_blob, position(raw_blob, 'data.bin') + 16))"
rewrite "${dir}/backup/obj_packed_overlap/data/default/obj_packed_overlap/all_1_1_0/data.packed" "$zero_offset"
damage_marker obj_full -v '\.proj/'
damage_marker obj_full_proj '\.proj/'
damage_marker enc_plain -v '\.proj/'
# The backup of `enc` holds the files encrypted: flip the last byte of the data.
encrypted_file="$(ls "${dir}"/backup/enc/data/default/enc/all_1_1_0/*.bin)"
rewrite "${encrypted_file}" "concat(substring(raw_blob, 1, length(raw_blob) - 1), char(bitXor(reinterpretAsUInt8(substring(raw_blob, length(raw_blob))), 1)))"

# Prints whether the last RESTORE failed with BACKUP_DAMAGED because of a checksum mismatch.
check="SELECT last_error_message LIKE 'Checksum mismatch for file %' FROM system.errors WHERE name = 'BACKUP_DAMAGED'"

echo "damaged backups"
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE compact_sync AS d_compact_sync FROM File('${dir}/backup/compact_sync/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'compact, buffered', ($check);
    RESTORE TABLE wide_sync AS d_wide_sync FROM File('${dir}/backup/wide_sync/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'wide, buffered', ($check);
    RESTORE TABLE marker_sync AS d_marker_sync FROM File('${dir}/backup/marker_sync/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'data, buffered', ($check);
    RESTORE TABLE marker_native AS d_marker_native FROM File('${dir}/backup/marker_native/')
        SETTINGS check_parts_by_reading_back = 1 FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'data, native copy read back', ($check);
    RESTORE TABLE packed_native AS d_packed_native FROM File('${dir}/backup/packed_native/')
        SETTINGS check_parts_by_reading_back = 1 FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'packed, native copy read back', ($check);
    RESTORE TABLE obj_packed AS d_obj_packed FROM File('${dir}/backup/obj_packed/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'object storage, packed', ($check);
    RESTORE TABLE obj_packed_proj AS d_obj_packed_proj FROM File('${dir}/backup/obj_packed_proj/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'object storage, packed, projection', ($check);
    RESTORE TABLE obj_packed_overlap AS d_obj_packed_overlap FROM File('${dir}/backup/obj_packed_overlap/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'object storage, packed, overlapping members', (SELECT last_error_message LIKE 'The index of %/data.packed is damaged%' FROM system.errors WHERE name = 'BACKUP_DAMAGED');
    RESTORE TABLE obj_full AS d_obj_full FROM File('${dir}/backup/obj_full/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'object storage, full', ($check);
    RESTORE TABLE obj_full_proj AS d_obj_full_proj FROM File('${dir}/backup/obj_full_proj/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'object storage, full, projection', ($check);
    RESTORE TABLE enc AS d_enc FROM File('${dir}/backup/enc/') SETTINGS check_parts_by_reading_back = 1 FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'encrypted in backup, read back', ($check);
    RESTORE TABLE enc_plain AS d_enc_plain FROM File('${dir}/backup/enc_plain/') FORMAT Null; -- { serverError BACKUP_DAMAGED }
    SELECT 'decrypted in backup', ($check);

    RESTORE TABLE compact_sync AS detached FROM File('${dir}/backup/compact_sync/') SETTINGS restore_broken_parts_as_detached = 1 FORMAT Null;
    SELECT 'detached', count(), (SELECT groupArray(reason) FROM system.detached_parts WHERE database = currentDatabase() AND table = 'detached') FROM detached;
    RESTORE TABLE marker_sync AS unchecked FROM File('${dir}/backup/marker_sync/') SETTINGS check_parts = 0 FORMAT Null;
    SELECT 'check_parts = 0', count(), sum(x) FROM unchecked;
    " "${local_args[@]}"
