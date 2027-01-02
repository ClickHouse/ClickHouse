#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>

#include <optional>
#include <string>
#include <string_view>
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

/** A file with this format version has a publication identifier, a `String`, right after the format version, and the
  * rest of the file is the same as with `SNAPSHOT_FORMAT_VERSION`. The readers ignore the identifier.
  *
  * It is the format of a storage that several servers write to. There the file is replaced by writes that are
  * conditional on its ETag (see `MetadataStorageFromPlainRewritableObjectStorage::SnapshotBase`), and the ETag of an
  * object is a function of its content on most object storages. A state is serialized to the same bytes every time, so
  * without the identifier a file would have the ETag of every earlier file with the same state: a server that still
  * has to publish an older state could replace a newer file once the storage has returned to the state of the file that
  * the server remembers (a part was written and removed again). The identifier is never repeated, so the ETag tells
  * one publication from another, not one state from another.
  *
  * The format of a storage with one writer is not changed, so that the read-only disks of the older versions keep
  * reading it. A disk of a version that does not know this format version lists the object storage instead, as for
  * any file that it cannot read.
  */
static constexpr UInt64 SNAPSHOT_FORMAT_VERSION_WITH_PUBLICATION_ID = 2;

/// Writes `SNAPSHOT_FORMAT_VERSION`, or `SNAPSHOT_FORMAT_VERSION_WITH_PUBLICATION_ID` if `publication_id` is not empty.
void writePlainRewritableSnapshot(const PlainRewritableRemoteLayout & layout, WriteBuffer & out, std::string_view publication_id = {});

/// Writes a file without the state, see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`.
void writePlainRewritableSnapshotWithoutState(WriteBuffer & out);

/// Returns nothing for a file without the state (see `SNAPSHOT_FORMAT_VERSION_WITHOUT_STATE`).
/// Throws `UNKNOWN_FORMAT_VERSION` if the file was written by a newer version that changed the format,
/// and other exceptions on malformed content.
std::optional<PlainRewritableRemoteLayout> readPlainRewritableSnapshot(ReadBuffer & in);

}
