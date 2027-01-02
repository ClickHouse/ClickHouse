#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/PackedFilesIO.h>
#include <IO/ReadSettings.h>
#include <Core/Names.h>
#include <base/defines.h>
#include <base/types.h>
#include <IO/ReadBuffer.h>

#include <atomic>
#include <mutex>
#include <optional>

namespace DB
{

class IDisk;
class ReadBufferFromFileBase;
using DiskPtr = std::shared_ptr<IDisk>;

/// Class that allows to read files from archive written by PackedFilesWriter.
///
/// Holds the archive index (file name -> offset+size within the archive). The index is
/// path-independent: it stays valid when the part is renamed or moved, because the offsets inside
/// the archive do not change. The disk and the archive's current path are supplied by the caller
/// to readFile, so a concurrent rename cannot leave the reader pointing at a stale location.
/// After `rememberLocation` it also keeps the blobs of the archive, for the disk and path they were found at.
class PackedFilesReader
{
public:
    /// Constructor that loads the index from an archive file on disk. The disk and path are used
    /// only to read the index here; they are not retained.
    PackedFilesReader(const DiskPtr & disk, const String & data_file_name, const ReadSettings & read_settings);

    /// Constructor that initializes the index by the provided one.
    explicit PackedFilesReader(PackedFilesIO::Index index_);

    /// Common read operations which return data from index.
    [[nodiscard]] bool exists(const std::string & file_name) const;
    [[nodiscard]] size_t getFileSize(const String & file_name) const;
    /// Recorded uncompressed size, or nullopt if not recorded (v0). Throws if file is absent.
    [[nodiscard]] std::optional<UInt64> getFileUncompressedSize(const String & file_name) const;
    [[nodiscard]] PackedFilesIO::FileOffset getFileOffsetAndSize(const String & file_name) const;
    [[nodiscard]] Names getFileNames() const;

    /// Returns read buffer to read requested file as a part of the archive file. The archive's
    /// current location (disk + path) is supplied by the caller, so a relocated part reads from
    /// the right place.
    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> readFile(
        const DiskPtr & disk,
        const String & data_file_name,
        const String & file_name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const;

    /// Lets `readFile` look up the blobs of the archive once instead of for every file in it. Call it only when the
    /// path of the archive leads to the archive that the index describes: a rewritten archive gets there on commit.
    void rememberLocation() const { remember_location.store(true, std::memory_order_release); }

    [[nodiscard]] const PackedFilesIO::Index & getIndex() const { return index; }

    static PackedFilesIO::Index readIndex(ReadBuffer & in);

    /// Turns off O_DIRECT and switches mmap to pread, which ReadBufferFromFileView needs under it.
    static ReadSettings disableDirectIOAndMmap(ReadSettings settings);

    /// Wraps an already opened archive buffer as a view over one member's [offset, offset + size) range.
    static std::unique_ptr<ReadBufferFromFileBase> viewMember(
        std::unique_ptr<ReadBufferFromFileBase> archive_buffer, const String & member_name, size_t offset, size_t size);

private:
    struct Location
    {
        String disk_name;
        String path;
        StoredObjects objects;
    };

    /// The blobs of the archive, or empty if the disk has to find them itself.
    StoredObjects getKnownObjects(const IDisk & disk, const String & path) const;

    /// Index of archive: immutable and path-independent.
    const PackedFilesIO::Index index;

    mutable std::atomic<bool> remember_location = false;
    mutable std::mutex location_mutex;
    mutable std::optional<Location> location TSA_GUARDED_BY(location_mutex);
};

}
