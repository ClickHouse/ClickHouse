#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A packed backup whose manifest or pack indexes were tampered with must fail closed on restore.

# Wide, full-storage parts of a small table are several small files, which the packed format bundles into packs_0000.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (a UInt64, s String) ENGINE=MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part=0, min_bytes_for_full_part_storage=0"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t SELECT number, toString(number) FROM numbers(50)"

# Usage: restore_tampered <mode> <expected error>
# Backs up t to its own S3 path, applies <mode> to one object of the backup and prints <expected error> if RESTORE reports it.
restore_tampered() {
    local mode=$1 expected=$2
    local backup="backups/${CLICKHOUSE_DATABASE}/${mode}" settings="SETTINGS backup_use_packed_format=1" object
    case $mode in
        add_num_packs) backup+=".tar"; object=$backup; settings="" ;;
        drop_index_member|shrink_index_member) object="$backup/packs_0000" ;;
        *) object="$backup/.backup" ;;
    esac
    local file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${mode}"

    ${CLICKHOUSE_CLIENT} --query "BACKUP TABLE t TO S3(s3_conn, '$backup') $settings" > /dev/null
    ${CLICKHOUSE_CLIENT} --query "SELECT * FROM s3(s3_conn, filename='$object', format='RawBLOB') FORMAT RawBLOB" > "$file"
    python3 - "$mode" "$file" <<'PY'
import io, re, struct, sys, tarfile

mode, path = sys.argv[1], sys.argv[2]
with open(path, "rb") as f:
    original = f.read()


def tamper_manifest(data):
    manifest = data.decode("utf-8")
    if mode == "add_num_packs":
        tampered = manifest.replace("<contents>", "<num_packs>1</num_packs><contents>", 1)
    elif mode == "drop_num_packs":
        tampered = re.sub(r"<num_packs>\d+</num_packs>", "", manifest, count=1)
    elif mode == "downgrade_version":
        tampered = re.sub(r"<version>\d+</version>", "<version>1</version>", manifest, count=1)
    elif mode == "drop_markers":
        tampered = manifest.replace("<packed>true</packed>", "")
    else:
        raise ValueError(mode)
    assert tampered != manifest, (mode, manifest)
    return tampered.encode("utf-8")


def tamper_archive():
    # num_packs > 0 in an archive backup: archives are never packed on write.
    out = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(original)) as tin, tarfile.open(fileobj=out, mode="w") as tout:
        assert ".backup" in tin.getnames(), tin.getnames()
        for item in tin.getmembers():
            data = tin.extractfile(item).read() if item.isfile() else None
            if item.name == ".backup":
                data = tamper_manifest(data)
                item.size = len(data)
            tout.addfile(item, io.BytesIO(data) if data is not None else None)
    return out.getvalue()


def tamper_pack_index():
    pack = original

    def read_varint(pos):
        value = shift = 0
        while True:
            byte = pack[pos]
            pos += 1
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return value, pos
            shift += 7

    def write_varint(value):
        out = bytearray()
        while True:
            byte = value & 0x7F
            value >>= 7
            out.append(byte | 0x80 if value else byte)
            if not value:
                return bytes(out)

    version = pack[0]
    entry_format = "<QQQ" if version >= 1 else "<QQ"
    entry_size = struct.calcsize(entry_format)
    (count,) = struct.unpack_from("<Q", pack, 1)
    pos = 9
    members = []
    for _ in range(count):
        length, pos = read_varint(pos)
        name = pack[pos:pos + length]
        pos += length
        members.append((name, struct.unpack_from(entry_format, pack, pos)))
        pos += entry_size

    if mode == "drop_index_member":
        # Drop the first member. Bodies keep their absolute offsets, and the shortened index is zero-padded back to
        # its original length, so every surviving member still resolves -- only the dropped one goes missing.
        members = members[1:]
    else:
        # Understate the first member's recorded size by one byte. Every field keeps its width, so the index still
        # parses and every member still resolves -- the only damage is the disagreement with the manifest.
        name, entry = members[0]
        members[0] = (name, entry[:1] + (entry[1] - 1,) + entry[2:])

    index = bytearray(pack[:1]) + struct.pack("<Q", len(members))
    for name, entry in members:
        index += write_varint(len(name)) + name + struct.pack(entry_format, *entry)
    index += b"\0" * (pos - len(index))
    return bytes(index) + pack[pos:]


if mode == "add_num_packs":
    tampered = tamper_archive()
elif mode in ("drop_index_member", "shrink_index_member"):
    tampered = tamper_pack_index()
else:
    tampered = tamper_manifest(original)
assert tampered != original, mode
with open(path, "wb") as f:
    f.write(tampered)
PY
    ${CLICKHOUSE_CLIENT} --s3_truncate_on_insert 1 \
        --query "INSERT INTO FUNCTION s3(s3_conn, filename='$object', format='RawBLOB') FORMAT RawBLOB" < "$file"
    rm -f "$file"

    ${CLICKHOUSE_CLIENT} --query "RESTORE TABLE t AS t_restored FROM S3(s3_conn, '$backup')" 2>&1 | grep -oF "$expected" | head -1
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_restored"
}

# A tar archive, because zip backups on S3 are rejected up front.
restore_tampered add_num_packs "Archive backup cannot contain packed objects"
# Restore must reject any disagreement between the manifest's <packed> markers and the pack indexes (membership or
# byte ranges): a dropped member would read as an own object of the same data_file_name.
restore_tampered drop_index_member "marked as packed in the metadata but no pack contains it"
restore_tampered shrink_index_member "in the pack index but the metadata declares"
# Without <num_packs> no pack index is loaded, so only the manifest's <packed> markers can catch it.
restore_tampered drop_num_packs "marked as packed in the metadata but no pack contains it"
restore_tampered drop_markers "is not marked as packed in the metadata"
restore_tampered downgrade_version "predates the packed format"
