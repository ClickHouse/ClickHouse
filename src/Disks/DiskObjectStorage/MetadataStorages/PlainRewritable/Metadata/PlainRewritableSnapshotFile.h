#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>

#include <optional>
#include <string>
#include <unordered_map>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// The whole state of a `plain_rewritable` disk: every directory with its remote (random) name mapped to
/// the logical path, and the files in it. It is what the metadata storage keeps in memory, in the flat
/// form that is loaded from the object storage and applied through `FsMetadata::applyLayout`.
using PlainRewritableRemoteLayout = std::unordered_map<std::string, DirectoryRemoteInfo>;

/** The snapshot file (`__meta/snapshot.bin`) is a compact serialized copy of `PlainRewritableRemoteLayout`.
  *
  * Building the state from scratch requires listing the `__meta` directory, reading every `prefix.path`
  * object in it and listing every directory, which is tens of thousands of requests even for a disk with
  * a single table. The snapshot is written by the disk that owns the data after its state changes and lets
  * read-only disks pointing to the same location obtain the whole state in a single request.
  *
  * The format is:
  * - a `VarUInt` format version (`SNAPSHOT_FORMAT_VERSION`), written as is;
  * - the rest of the file is compressed with `ZSTD` in the native ClickHouse framing
  *   (`CompressedWriteBuffer`, checksummed blocks of at most 1 MiB of uncompressed data) and contains:
  *   - `VarUInt` number of directories, then for every directory, ordered by path:
  *     - `String` logical path (normalized, `""` for the root), `String` remote path, `String` ETag of `prefix.path`,
  *       `Int64` last modification time, `UInt8` whether `prefix.path` lists the files explicitly (see `PrefixPath.h`);
  *     - `VarUInt` number of files, then for every file, ordered by name:
  *       - `String` name, `VarUInt` size in bytes, `Int64` last modification time,
  *         `String` key of the blob (empty if the blob is at the default location, see `FileRemoteInfo::blob_key`).
  *
  * The snapshot describes the state at some moment in the past and is not guaranteed to be consistent with
  * the objects present in the storage at the moment of reading. This is acceptable for the way `MergeTree`
  * tables use the disk, see the comments in `MetadataStorageFromPlainRewritableObjectStorage::load`.
  */
static constexpr UInt64 SNAPSHOT_FORMAT_VERSION = 1;

/** A file with this format version has no state in it, and the readers load the state by listing the object storage,
  * as if there were no file. A disk that could not write its changes to the snapshot file replaces the file with
  * such one (see `MetadataStorageFromPlainRewritableObjectStorage::SnapshotBase`). The file is not removed instead,
  * because it is replaced by conditional writes, and some object storages apply a write that is conditional on the ETag
  * of an object to an object that does not exist.
  *
  * The rest of the file is a random string, so that every such file, and so its ETag, differs from every other one.
  */
static constexpr UInt64 SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE = 0;

void writePlainRewritableSnapshot(const PlainRewritableRemoteLayout & layout, WriteBuffer & out);

/// Writes a file without the state, see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`.
void writePlainRewritableSnapshotWithoutState(WriteBuffer & out);

/// Returns nothing for a file without the state (see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`).
/// Throws `UNKNOWN_FORMAT_VERSION` if the file was written by a newer version that changed the format,
/// and other exceptions on malformed content.
std::optional<PlainRewritableRemoteLayout> readPlainRewritableSnapshot(ReadBuffer & in);

}
