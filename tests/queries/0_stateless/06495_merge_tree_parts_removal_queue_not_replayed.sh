#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

# A disk with `local` metadata keeps the queue of removed blobs in a file next to the metadata, and when the disk
# starts, its removal thread removes the blobs of that queue from the object storage. The disk of `mergeTreeParts`
# only reads, and the query needs only `READ` on the source, so the disk does not take the queue, also when its
# description does not mention `persistent_removal_log` (with it, the description is rejected).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_removal_queue_${CLICKHOUSE_DATABASE}"
USER="user_mtpq_${CLICKHOUSE_DATABASE}"

rm -rf "${ROOT}"
mkdir -p "${ROOT}/data" "${ROOT}/metadata/all_1_1_0" "${ROOT}/metadata/.metadata"
printf 'must survive' > "${ROOT}/data/victim"

# A queue with one blob to remove, `data/victim`, in the format of `PersistentRemovalQueue`.
python3 -c "
import struct, sys
def varint(n):
    out = bytearray()
    while n >= 128:
        out.append((n & 127) | 128)
        n >>= 7
    return bytes(out) + bytes([n])
path = (sys.argv[1] + '/data/victim').encode()
with open(sys.argv[1] + '/metadata/.metadata/blobs_to_remove.log', 'wb') as log:
    log.write(struct.pack('<IB', 0, 0) + varint(len(path)) + path + b'\0' + struct.pack('<Q', 12))
" "${ROOT}"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};
    GRANT READ ON FILE TO ${USER};"

${CLICKHOUSE_CLIENT} --user "${USER}" --query "CHECK GRANT WRITE ON FILE"

# The disk is created and started, because there is a part to read, and the read fails, because the part is empty.
${CLICKHOUSE_CLIENT} --user "${USER}" --query "
    SELECT count() FROM mergeTreeParts(
        structure('x UInt8'),
        parts(Wide(path = 'all_1_1_0/', marks_count = 2, ranges = [(0, 1)], has_lightweight_delete = 0)),
        disk(type = object_storage, object_storage_type = local, metadata_type = local,
            path = '${ROOT}/data/', metadata_path = '${ROOT}/metadata/'),
        table_settings(index_granularity_bytes = 10485760))" 2>&1 | grep -o -m 1 "CORRUPTED_DATA\|ACCESS_DENIED\|BAD_ARGUMENTS" | head -n 1

test -f "${ROOT}/data/victim" && echo "the blob of the queue is still there" || echo "the blob of the queue was removed"
test -f "${ROOT}/metadata/.metadata/blobs_to_remove.log" && echo "the queue is still there" || echo "the queue was removed"

${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
rm -rf "${ROOT}"
