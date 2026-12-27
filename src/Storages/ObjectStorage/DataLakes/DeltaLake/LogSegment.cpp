#include <Storages/ObjectStorage/DataLakes/DeltaLake/LogSegment.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>

#include <algorithm>
#include <map>
#include <unordered_map>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
}

namespace DeltaLake
{

namespace
{

constexpr auto LOG_DIRECTORY = "_delta_log";
constexpr size_t VERSION_LENGTH = 20;
constexpr size_t MULTI_PART_NUMBER_LENGTH = 10;
constexpr size_t UUID_LENGTH = 36;

bool isDecimalNumber(std::string_view str)
{
    return !str.empty() && std::all_of(str.begin(), str.end(), [](char c) { return c >= '0' && c <= '9'; });
}

struct LogListing
{
    std::vector<LogFile> files;
    /// The key prefix of the log directory, with the trailing slash.
    std::string log_path;
};

LogListing listLog(const DB::IObjectStorage & object_storage, const std::string & table_path)
{
    /// The listing visits the objects in the subdirectories too (the sidecars of V2 checkpoints, staged commits),
    /// so the attributes are collected for all of them, and taken for the files directly in the log directory.
    std::unordered_map<std::string, DB::ObjectMetadata> attributes;
    const auto listing = DB::listPrefixNonRecursive(
        object_storage, table_path, LOG_DIRECTORY, /* name_prefix */ "",
        [&](const DB::RelativePathWithMetadata & object)
        {
            if (object.metadata)
                attributes.emplace(object.relative_path, *object.metadata);
            return true;
        });

    LogListing result;
    for (const auto & key : listing.matched)
    {
        const auto name_pos = key.rfind('/') == std::string::npos ? 0 : key.rfind('/') + 1;
        if (result.log_path.empty())
            result.log_path = key.substr(0, name_pos);

        auto file = tryParseLogFileName(std::string_view(key).substr(name_pos));
        if (!file)
            continue;

        file->path = key;
        if (auto it = attributes.find(key); it != attributes.end())
        {
            file->metadata = it->second;

            /// A checkpoint is written in one request, so an empty file is a failed write of a checkpoint.
            if (file->isCheckpoint() && it->second.is_size_known && it->second.size_bytes == 0)
                continue;
        }
        result.files.push_back(std::move(*file));
    }
    return result;
}

/// The files of the newest complete checkpoint among `checkpoints`, all of which have versions not greater than needed.
std::vector<LogFile> chooseCheckpoint(std::vector<LogFile> checkpoints)
{
    std::map<UInt64, std::vector<LogFile>, std::greater<>> by_version;
    for (auto & file : checkpoints)
        by_version[file.version].push_back(std::move(file));

    for (auto & [version, files] : by_version)
    {
        /// A checkpoint in one file. If a version has several of them, they have the same content.
        const LogFile * single = nullptr;
        auto priority = [](const LogFile & file)
        {
            if (file.type == LogFile::Type::ClassicCheckpoint)
                return 0;
            if (file.type == LogFile::Type::UUIDCheckpoint)
                return file.is_json ? 2 : 1;
            return 3;
        };
        for (const auto & file : files)
        {
            if (file.type == LogFile::Type::MultiPartCheckpoint && file.num_parts != 1)
                continue;
            if (!single || priority(file) < priority(*single))
                single = &file;
        }
        if (single)
            return {*single};

        /// A multi-part checkpoint is complete if all of its parts are present. Writers can leave the parts
        /// of several checkpoints with different numbers of parts at one version.
        std::map<UInt32, std::map<UInt32, const LogFile *>> parts_by_count;
        for (const auto & file : files)
            parts_by_count[file.num_parts].emplace(file.part, &file);

        for (const auto & [num_parts, parts] : parts_by_count)
        {
            if (parts.size() != num_parts)
                continue;
            std::vector<LogFile> result;
            result.reserve(parts.size());
            for (const auto & [_, file] : parts)
                result.push_back(*file);
            return result;
        }
    }
    return {};
}

void checkNoGaps(const std::vector<LogFile> & commits, const std::string & table_path)
{
    for (size_t i = 1; i < commits.size(); ++i)
    {
        if (commits[i].version != commits[i - 1].version + 1)
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The transaction log of the Delta Lake table at `{}` has a gap between the commits of versions {} and {}",
                table_path, commits[i - 1].version, commits[i].version);
    }
}

}

std::optional<LogFile> tryParseLogFileName(std::string_view file_name)
{
    std::vector<std::string_view> parts;
    size_t pos = 0;
    while (true)
    {
        const auto dot = file_name.find('.', pos);
        parts.push_back(file_name.substr(pos, dot == std::string_view::npos ? dot : dot - pos));
        if (dot == std::string_view::npos)
            break;
        pos = dot + 1;
    }

    if (parts.size() < 2 || parts[0].size() != VERSION_LENGTH || !isDecimalNumber(parts[0]))
        return {};

    LogFile file;
    if (!DB::tryParse(file.version, parts[0]))
        return {};

    if (parts.size() == 2 && parts[1] == "json")
    {
        file.type = LogFile::Type::Commit;
        file.is_json = true;
        return file;
    }

    if (parts[1] != "checkpoint")
        return {};

    if (parts.size() == 3 && parts[2] == "parquet")
    {
        file.type = LogFile::Type::ClassicCheckpoint;
        return file;
    }

    if (parts.size() == 4 && parts[2].size() == UUID_LENGTH && (parts[3] == "json" || parts[3] == "parquet"))
    {
        file.type = LogFile::Type::UUIDCheckpoint;
        file.is_json = parts[3] == "json";
        return file;
    }

    if (parts.size() == 5 && parts[4] == "parquet"
        && parts[2].size() == MULTI_PART_NUMBER_LENGTH && isDecimalNumber(parts[2])
        && parts[3].size() == MULTI_PART_NUMBER_LENGTH && isDecimalNumber(parts[3])
        && DB::tryParse(file.part, parts[2]) && DB::tryParse(file.num_parts, parts[3])
        && file.part >= 1 && file.part <= file.num_parts)
    {
        file.type = LogFile::Type::MultiPartCheckpoint;
        return file;
    }

    return {};
}

LogSegment LogSegment::build(
    const DB::IObjectStorage & object_storage, const std::string & table_path, std::optional<UInt64> version, LoggerPtr log)
{
    auto listing = listLog(object_storage, table_path);

    std::vector<LogFile> checkpoints;
    std::vector<LogFile> commits;
    for (auto & file : listing.files)
    {
        if (version && file.version > *version)
            continue;
        if (file.isCheckpoint())
            checkpoints.push_back(std::move(file));
        else
            commits.push_back(std::move(file));
    }

    LogSegment segment;
    segment.log_path = std::move(listing.log_path);
    segment.checkpoint_parts = chooseCheckpoint(std::move(checkpoints));
    if (!segment.checkpoint_parts.empty())
    {
        segment.checkpoint_version = segment.checkpoint_parts.front().version;
        std::erase_if(commits, [&](const LogFile & file) { return file.version <= *segment.checkpoint_version; });
    }

    std::sort(commits.begin(), commits.end(), [](const LogFile & lhs, const LogFile & rhs) { return lhs.version < rhs.version; });
    segment.commits = std::move(commits);

    if (segment.commits.empty() && !segment.checkpoint_version)
    {
        if (version)
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "The Delta Lake table at `{}` has no version {}: its transaction log has no commits or checkpoints up to it",
                table_path, *version);
        throw DB::Exception(
            DB::ErrorCodes::FILE_DOESNT_EXIST,
            "Cannot find the transaction log of the Delta Lake table at `{}`: there are no commits or checkpoints in `{}`",
            table_path, LOG_DIRECTORY);
    }

    /// The versions before the first commit are in the checkpoint. Without a checkpoint the log must start
    /// from the first version: otherwise the data files added by the cleaned up commits are not known.
    const UInt64 first_expected_version = segment.checkpoint_version ? *segment.checkpoint_version + 1 : 0;
    if (!segment.commits.empty() && segment.commits.front().version != first_expected_version)
    {
        if (segment.checkpoint_version)
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The transaction log of the Delta Lake table at `{}` has a gap between the checkpoint of version {} "
                "and the next commit of version {}",
                table_path, *segment.checkpoint_version, segment.commits.front().version);
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "The transaction log of the Delta Lake table at `{}` starts from the commit of version {} "
            "and has no checkpoint for the versions before it",
            table_path, segment.commits.front().version);
    }
    checkNoGaps(segment.commits, table_path);

    segment.version = segment.commits.empty() ? *segment.checkpoint_version : segment.commits.back().version;
    if (version && segment.version != *version)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The Delta Lake table at `{}` has no version {}: the latest version up to it is {}",
            table_path, *version, segment.version);

    LOG_TEST(
        log, "Log segment of version {}: checkpoint version {} in {} file(s), {} commit(s)",
        segment.version, segment.checkpoint_version ? DB::toString(*segment.checkpoint_version) : "none",
        segment.checkpoint_parts.size(), segment.commits.size());

    return segment;
}

std::vector<LogFile> listCommits(
    const DB::IObjectStorage & object_storage, const std::string & table_path, UInt64 start_version, std::optional<UInt64> end_version)
{
    if (end_version && start_version > *end_version)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS, "The start version {} cannot be greater than the end version {}", start_version, *end_version);

    auto listing = listLog(object_storage, table_path);

    std::vector<LogFile> commits;
    for (auto & file : listing.files)
    {
        if (file.isCheckpoint() || file.version < start_version || (end_version && file.version > *end_version))
            continue;
        commits.push_back(std::move(file));
    }
    std::sort(commits.begin(), commits.end(), [](const LogFile & lhs, const LogFile & rhs) { return lhs.version < rhs.version; });

    if (commits.empty() || commits.front().version != start_version)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The transaction log of the Delta Lake table at `{}` has no commit of version {}{}",
            table_path, start_version,
            commits.empty() ? "" : fmt::format(": the first commit from it is of version {}", commits.front().version));

    checkNoGaps(commits, table_path);

    if (end_version && commits.back().version != *end_version)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The transaction log of the Delta Lake table at `{}` has no commit of version {}: the last commit is of version {}",
            table_path, *end_version, commits.back().version);

    return commits;
}

}
