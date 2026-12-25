#pragma once

#include <Core/Types.h>
#include <Common/Logger.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace DeltaLake
{

/// A file of the transaction log (`_delta_log`) of a Delta Lake table.
struct LogFile
{
    enum class Type : uint8_t
    {
        /// `<version>.json`
        Commit,
        /// `<version>.checkpoint.parquet`
        ClassicCheckpoint,
        /// `<version>.checkpoint.<part>.<parts>.parquet`
        MultiPartCheckpoint,
        /// `<version>.checkpoint.<uuid>.json` or `<version>.checkpoint.<uuid>.parquet` (a V2 checkpoint)
        UUIDCheckpoint,
    };

    Type type = Type::Commit;
    UInt64 version = 0;
    /// The key of the file in the object storage.
    std::string path;
    /// The attributes of the object from the listing of the log directory, if the object storage reports them.
    std::optional<DB::ObjectMetadata> metadata;
    /// For a part of a multi-part checkpoint: its number, starting from 1, and the number of the parts.
    UInt32 part = 0;
    UInt32 num_parts = 0;
    /// Whether the file is in the JSON format (commits and some V2 checkpoints) rather than in Parquet.
    bool is_json = false;

    [[nodiscard]] bool isCheckpoint() const { return type != Type::Commit; }

    /// The modification time in milliseconds since the epoch, if the object storage reports it.
    [[nodiscard]] std::optional<Int64> getLastModifiedMilliseconds() const
    {
        if (!metadata || !metadata->is_last_modified_known)
            return {};
        return metadata->last_modified.epochMicroseconds() / 1000;
    }
};

/// Recognizes the name of a commit or of a checkpoint in `_delta_log`. `path` and `metadata`
/// of the result are not filled. Other files (checksums, compacted commits, unknown files) are not recognized:
/// they are optional and do not change what a snapshot contains.
std::optional<LogFile> tryParseLogFileName(std::string_view file_name);

/// The files of the log that make up one version of the table: at most one checkpoint (which can have
/// several parts) and the commits after it, up to the version.
struct LogSegment
{
    UInt64 version = 0;
    /// The version of the checkpoint, if there is one.
    std::optional<UInt64> checkpoint_version;
    /// The files of the checkpoint, in the order of their parts. Empty without a checkpoint.
    std::vector<LogFile> checkpoint_parts;
    /// The commits after the checkpoint, in the ascending order of versions, without gaps.
    std::vector<LogFile> commits;
    /// The key prefix of the log directory, with the trailing slash.
    std::string log_path;

    /// Lists the log of the table at `table_path` and chooses the files for `version`, or for the latest version.
    static LogSegment build(
        const DB::IObjectStorage & object_storage, const std::string & table_path, std::optional<UInt64> version, LoggerPtr log);
};

/// The commits of the versions from `start_version` to `end_version` (to the latest one, if not specified),
/// in the ascending order of versions, without gaps. For the change data feed.
std::vector<LogFile> listCommits(
    const DB::IObjectStorage & object_storage, const std::string & table_path, UInt64 start_version, std::optional<UInt64> end_version);

}
