#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: IcebergLocal needs the USE_AVRO build option.
# A manifest entry may leave its snapshot id and its data sequence number unset only while its status
# is ADDED, because they are then inherited from the manifest list; an EXISTING entry has to carry
# both (https://iceberg.apache.org/spec/#sequence-number-inheritance), so an entry that leaves one of
# them out has to be rejected -- each case below leaves out exactly one of the two. The bounds that a
# manifest records for the referenced data file of a position delete file are only a pruning hint
# (https://iceberg.apache.org/spec/#manifests), so a delete file that declares one of them still
# deletes the rows it names. ClickHouse writes well-formed manifests only, so each case patches the
# Avro manifest of a freshly written table in place (null codec, so no re-encoding is needed).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lake/"

trap '${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE} SYNC"; rm -rf "${TABLE_PATH}"' EXIT

# patch_manifest <manifest file> <mode> <path of the referenced data file>
patch_manifest()
{
    python3 - "$@" <<'PY'
import sys

path, mode, referenced = sys.argv[1], sys.argv[2], sys.argv[3].encode()
data = bytearray(open(path, 'rb').read())
assert data[:4] == b'Obj\x01', 'not an Avro object container file'

def read_varint(pos):
    shift = result = 0
    while data[pos] & 0x80:
        result |= (data[pos] & 0x7F) << shift
        pos += 1
        shift += 7
    result |= data[pos] << shift
    return (result >> 1) ^ -(result & 1), pos + 1

def write_varint(value):
    value = (value << 1) ^ (value >> 63)
    out = bytearray()
    while value >> 7:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)

# The header ends with a 16-byte sync marker that is repeated after every data block, so the last 16
# bytes of the file say what to look for. A block starts with its record count and its byte size; the
# size has to be rewritten when an entry changes length.
block = data.index(data[-16:]) + 16
row_count, pos = read_varint(block)
block_size, pos = read_varint(pos)
entry = pos
delta = 0
if mode.startswith('without_'):
    # `lower_bounds` and `upper_bounds` map a field id to the serialized bound. For a position delete
    # file both hold the path of the referenced data file under the synthetic field id 2147483546, so
    # renaming that key in one of them hides that side of the pair from the reader.
    assert mode in ('without_lower_bound', 'without_upper_bound'), mode
    bound = write_varint(2147483546) + write_varint(len(referenced)) + referenced
    assert data.count(bound) == 2, 'the referenced path is not in both bounds'
    at = data.index(bound)
    if mode == 'without_upper_bound':
        at = data.index(bound, at + 1)
    data[at:at + 5] = write_varint(2147483544)
else:
    # `status` is the first field of an entry: 1 (ADDED) is the zigzag byte 0x02, 0 (EXISTING) 0x00.
    assert data[entry] == 2, 'the first entry is not ADDED'
    data[entry] = 0
    if mode == 'existing_without_snapshot_id':
        # `snapshot_id` and `sequence_number` are both ["null", "long"] and both unset on an ADDED
        # entry. Make `snapshot_id` null and `sequence_number` an explicit 1, so the snapshot id is
        # the only field the entry lacks and only its own check can reject the read.
        branch, after_branch = read_varint(entry + 1)
        assert branch == 1, 'snapshot_id is already the null branch'
        _, after_snapshot = read_varint(after_branch)
        sequence_branch, after_sequence = read_varint(after_snapshot)
        assert sequence_branch == 0, 'sequence_number is not the null branch'
        prefix = b'\x00' + b'\x00' + write_varint(1) + write_varint(1)
        delta = len(prefix) - (after_sequence - entry)
        data[entry:after_sequence] = prefix

open(path, 'wb').write(
    bytes(data[:block]) + write_varint(row_count) + write_varint(block_size + delta) + bytes(data[entry:]))
PY
}

# run_case <what the patched manifest says> <which manifest to patch> <patch mode>. The table is one
# data manifest with one ADDED entry and one position delete manifest naming its data file.
run_case()
{
    local out
    echo "-- $1"
    rm -rf "${TABLE_PATH}"
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 -m --query "
        DROP TABLE IF EXISTS ${TABLE} SYNC;
        CREATE TABLE ${TABLE} (id Int64, tag String) ENGINE = IcebergLocal('${TABLE_PATH}') ORDER BY id;
        INSERT INTO ${TABLE} SELECT number, 'r' FROM numbers(12);
        DELETE FROM ${TABLE} WHERE id % 4 = 1;"
    if [ "$2" = delete ]; then
        out=$(grep -l -a -F -- '-deletes.parquet' "${TABLE_PATH}"metadata/*.avro)
        patch_manifest "${out}" "$3" "$(ls "${TABLE_PATH}"data/data-*.parquet)"
    elif [ "$2" = data ]; then
        out=$(grep -L -a -F -- '-deletes.parquet' "${TABLE_PATH}"metadata/*.avro | grep -v '/snap-')
        patch_manifest "${out}" "$3" ''
    fi
    out=$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM icebergLocal('${TABLE_PATH}')
        SETTINGS use_iceberg_metadata_files_cache = 0, optimize_trivial_count_query = 0" 2>&1)
    grep -m1 -oF ICEBERG_SPECIFICATION_VIOLATION <<< "${out}" || head -n1 <<< "${out}"
}

run_case "the table reads correctly before a manifest is patched" none none
run_case "an EXISTING entry without a data sequence number" data existing
run_case "an EXISTING entry without a snapshot id" data existing_without_snapshot_id
run_case "a delete file without a lower bound on the referenced data file" delete without_lower_bound
run_case "a delete file without an upper bound on the referenced data file" delete without_upper_bound
