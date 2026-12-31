#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# Tag no-object-storage: the test needs its own `local` object storage, whose snapshot file it rewrites
# Tag no-replicated-database: a plain_rewritable disk must not be shared between replicas
# Tag no-shared-merge-tree: the parts under the disk root are not the part set SharedMergeTree reads

# `__meta/snapshot.bin` of a plain_rewritable disk is a compact copy of the whole state that a read-only
# disk loads in a single request instead of listing the object storage; the file starts with a format
# version and continues with ZSTD-compressed records of the directories and their files
# (src/Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PlainRewritableSnapshotFile.h).
# A reader applies a well-formed file as it is, even when it describes an older state, and a file it
# cannot parse only costs it the shortcut: the state is then loaded by listing the object storage
# (MetadataStorageFromPlainRewritableObjectStorage::tryReadSnapshotFile and ::load). So the row count of
# the read-only table tells which of the two happened: 10 rows for the state the stale snapshot
# describes, 20 rows for the state that is really in the object storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES}/06070/${CLICKHOUSE_DATABASE}/"
snapshot="${disk_path}__meta/snapshot.bin"
# Outside the disk root: an unexpected object under it would change what listing finds.
stale="${CLICKHOUSE_TMP}/06070_${CLICKHOUSE_DATABASE}.snapshot"
reader_disk="06070_reader_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (x UInt64) ORDER BY x
SETTINGS table_disk = true,
  disk = disk(
      name = 06070_writer_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0, -- the readers see the snapshot of the state right after every commit
      path = '${disk_path}');
-- No merge may replace the part that the snapshot kept below is going to name.
SYSTEM STOP MERGES writer;
INSERT INTO writer SELECT number FROM numbers(10)"

cp "$snapshot" "$stale"

# After the DETACH only this script changes the snapshot file.
${CLICKHOUSE_CLIENT} --query "
INSERT INTO writer SELECT number FROM numbers(10);
DETACH TABLE writer SYNC"

# `SYSTEM RESTART DISK` loads the state of the disk in the thread of the query, and the fall back to
# listing logs the exception it swallows at the Error level, which the harness forwards to the stderr
# of the client. `send_logs_level` keeps it out of there; the row count is what the test asserts.
count_through_reader() { # $1 = label
    ${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
        SYSTEM RESTART DISK ${reader_disk}; SELECT '$1', count() FROM reader"
}

# Replaces the file as the disk does, by renaming a new file over it. A reader skips a file whose mtime, inode and
# size did not change, and after a rewrite in place with the same size only mtime differs, if its resolution allows.
replace_snapshot() { # stdin = the new contents
    cat > "${snapshot}.new"
    mv "${snapshot}.new" "$snapshot"
}

# `clickhouse-compressor --codec ZSTD` writes exactly the framing the reader accepts: checksummed
# blocks with the ZSTD method byte and at most 1 MiB of data each. `\x01` is the format version.
reject() { # $1 = label, $2 = the records of the directories, with the escapes of printf
    { printf '\x01'; printf '%b' "$2" | ${CLICKHOUSE_COMPRESSOR} --codec ZSTD; } | replace_snapshot
    count_through_reader "$1"
}

# A directory record is: path, remote path, ETag, last modification time, whether `prefix.path` lists
# the files explicitly, number of files. A file record is: name, size, last modification time, blob key.
mtime='\x00\x00\x00\x00\x00\x00\x00\x00'
root_dir="\x00\x03aaa\x00${mtime}\x00\x00"
one_file="\x01f\x00${mtime}\x00"

# The reader reads the stale file, trusts it and reports the state of the first commit.
cp "$stale" "$snapshot"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader (x UInt64) ORDER BY x
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = ${reader_disk},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path}');
SELECT 'stale but well-formed', count() FROM reader"

# A format version that this server does not know, in front of the records of the stale file, which are
# the ones the reader accepted above: only the version check can reject this file, and if it did not,
# the reader would report the 10 rows of the first commit instead of falling back to listing.
{ printf '\x02'; tail -c +2 "$stale"; } | replace_snapshot
count_through_reader 'unknown format version'

# The flag of the explicit file list is neither 0 nor 1. The rest of the record is well-formed and the
# file ends behind it, so without the check of the flag this snapshot would be applied as the state of a
# disk that has only its root directory and no file in it.
reject 'flag of the file list is 2' "\x01\x00\x03aaa\x00${mtime}\x02\x00"

# Two directories claim the same remote path, so a directory could be loaded under the path of another.
# Both records are otherwise well-formed, so only the check of the remote path can reject this file.
reject 'duplicate remote path' "\x02${root_dir}\x01b\x03aaa\x00${mtime}\x00\x00"

# One directory lists the same file name twice.
reject 'duplicate file in a directory' "\x01\x00\x03aaa\x00${mtime}\x00\x02${one_file}${one_file}"

# Two records for the same logical path.
reject 'duplicate directory' "\x02${root_dir}\x00\x03bbb\x00${mtime}\x00\x00"

# One more byte behind the last directory the file announces.
reject 'data behind the last directory' "\x01${root_dir}\xff"

# The state of a disk always has the root directory, and this file has only `x`.
reject 'no root directory' "\x01\x01x\x03aaa\x00${mtime}\x00\x00"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC; ATTACH TABLE writer; DROP TABLE writer SYNC"
rm "$stale"
