#pragma once

#include <IO/IFileBasedSourceReader.h>
#include <IO/OpenedFileCache.h>
#include <IO/PlatformFileIO.h>
#include <IO/ReadSettings.h>
#include <Common/Logger.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// Reads from local filesystem.
/// Opens the file of an object once and reads that file for all source requests, also when another file replaces it at its path.
class LocalSourceReader : public IFileBasedSourceReader
{
public:
    explicit LocalSourceReader(ReadSettings read_settings_ = {})
        : read_settings(std::move(read_settings_)) {}

    /// Opens the file of `object` if it is not open yet, and returns the version of the opened file.
    /// `object.bytes_size` only selects direct IO: the opened file can have another size.
    /// @param current_version  The version of the file that was at the path right before. If it is not set, or the
    ///                         descriptors cache has another file, the file is opened without that cache.
    const PlatformFileVersion & openFile(const StoredObject & object, const std::optional<PlatformFileVersion> & current_version)
    {
        return getFile(object, current_version).version;
    }

    std::unique_ptr<ReadBufferFromFileBase> open(const StoredObject & object) override;

    [[nodiscard]] String name() const override { return "LocalSourceReader"; }

private:
    struct File
    {
        OpenedFileCache::OpenedFilePtr opened_file;
        int flags;
        PlatformFileVersion version;
    };

    [[nodiscard]] File createFile(const StoredObject & object, bool use_descriptors_cache) const;
    const File & getFile(const StoredObject & object, const std::optional<PlatformFileVersion> & current_version);

    ReadSettings read_settings;
    UnorderedMapWithMemoryTracking<String, File> files;
    LoggerPtr log = getLogger("LocalSourceReader");
};

}
