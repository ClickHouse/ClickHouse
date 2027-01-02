#include <base/pathToString.h>
#include <Storages/StorageFile.h>
#include <Common/KernelFileDescriptor.h>
#include <Storages/StorageFactory.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/PartitionedSink.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/Distributed/DistributedAsyncInsertSource.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/HivePartitioningUtils.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/functional/hash.hpp>

#include <Access/ContextAccess.h>
#include <Access/Common/AccessFlags.h>

#include <Interpreters/Context.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ClusterFunctionReadTask.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>

#include <IO/CompressionMethod.h>
#include <IO/MMapReadBufferFromFile.h>
#include <IO/WithFileName.h>
#include <IO/MMapReadBufferFromFileDescriptor.h>
#include <IO/PlatformFileIO.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadBufferWrapperBase.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <IO/Archives/createArchiveReader.h>
#include <IO/Archives/IArchiveReader.h>
#include <IO/Archives/ArchiveEntryPositions.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/AsynchronousReadBufferFromFile.h>
#include <Disks/IO/getIOUringReader.h>

#include <Formats/FormatFactory.h>
#include "config.h"
#if USE_PARQUET
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#endif
#include <Formats/ParseError.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/FormatParserSharedResources.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Formats/InputFormatErrorsLogger.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Common/Exception.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/TopKThresholdTracker.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Transforms/ExtractColumnsTransform.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/ConstChunkGenerator.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Common/CurrentThread.h>
#include <Common/checkStackSize.h>
#include <Common/escapeForFileName.h>
#include <Common/FailPoint.h>
#include <Common/typeid_cast.h>
#include <Common/parseGlobs.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/re2.h>
#include <Common/ErrnoException.h>
#include <Common/saturatedDuration.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/SchemaInferenceUtils.h>
#include <base/defines.h>

#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <Core/SettingsQuirks.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <fcntl.h>
#include <unistd.h>
#include <filesystem>
#include <shared_mutex>
#include <algorithm>
#include <limits>
#include <optional>
#include <unordered_set>

#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/String.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>

namespace ProfileEvents
{
    extern const Event CreatedReadBufferOrdinary;
    extern const Event CreatedReadBufferMMap;
    extern const Event CreatedReadBufferMMapFailed;
    extern const Event EngineFileLikeReadFiles;
    extern const Event QueryConditionCacheHits;
    extern const Event QueryConditionCacheMisses;
    extern const Event ParquetPrunedRowGroups;
}

namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_archive_path_syntax;
    extern const SettingsBool engine_file_allow_create_multiple_files;
    extern const SettingsBool engine_file_empty_if_not_exists;
    extern const SettingsBool engine_file_skip_empty_files;
    extern const SettingsBool engine_file_skip_failed_data_files;
    extern const SettingsBool engine_file_truncate_on_insert;
    extern const SettingsString input_format_record_errors_file_path;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsMaxThreads max_parsing_threads;
    extern const SettingsNonZeroUInt64 max_read_buffer_size;
    extern const SettingsBool optimize_count_from_files;
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsBool parallelize_output_from_storages;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_file;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsLocalFSReadMethod storage_file_read_method;
    extern const SettingsBool use_cache_for_count_from_files;
    extern const SettingsBool use_parquet_metadata_cache;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsInt64 zstd_window_log_max;
    extern const SettingsBool enable_parsing_to_custom_serialization;
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsUInt64 max_streams_for_files_processing_in_cluster_functions;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int READONLY;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int INCORRECT_FILE_NAME;
    extern const int FILE_DOESNT_EXIST;
    extern const int FILE_ALREADY_EXISTS;
    extern const int TIMEOUT_EXCEEDED;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int CANNOT_STAT;
    extern const int LOGICAL_ERROR;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int CANNOT_PARSE_TEXT;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int CANNOT_DECOMPRESS;
    extern const int CORRUPTED_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int ZLIB_INFLATE_FAILED;
    extern const int LZMA_STREAM_DECODER_FAILED;
    extern const int ZSTD_DECODER_FAILED;
    extern const int BZIP2_STREAM_DECODER_FAILED;
    extern const int LZ4_DECODER_FAILED;
    extern const int SNAPPY_UNCOMPRESS_FAILED;
    extern const int BROTLI_READ_FAILED;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int INCORRECT_DATA;
    extern const int UNKNOWN_DISTRIBUTED_ASYNC_INSERT_FORMAT_VERSION;
    extern const int AVRO_EXCEPTION;
    extern const int UNKNOWN_PROTOBUF_FORMAT;
    extern const int CANNOT_SKIP_UNKNOWN_FIELD;
    extern const int UNKNOWN_TYPE;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int INCORRECT_INDEX;
    extern const int ILLEGAL_PREWHERE;
    extern const int SYNTAX_ERROR;
    extern const int INVALID_TEMPLATE_FORMAT;
    extern const int TYPE_MISMATCH;
    extern const int CANNOT_APPEND_TO_FILE;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int CANNOT_DETECT_FORMAT;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int UNSUPPORTED_METHOD;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_MANY_ROWS;
    extern const int FILE_CHANGED_DURING_READ;
}

namespace FailPoints
{
    extern const char file_read_inject_version_token_mismatch[];
    extern const char file_top_k_query_condition_cache_inject_file_change[];
}

using String = std::string;

namespace
{
/// A transform applied to the rows the input format has read (filling in default values,
/// extracting subcolumns), which records that it threw. Its errors come from the query - for
/// example, from a default expression - rather than from the file, whatever their error codes,
/// so `engine_file_skip_failed_data_files` must not skip the file because of them.
template <typename Transform>
class RowTransformTrackingErrors final : public Transform
{
public:
    template <typename... Args>
    explicit RowTransformTrackingErrors(std::shared_ptr<std::atomic<bool>> failed_, Args &&... args)
        : Transform(std::forward<Args>(args)...)
        , failed(std::move(failed_))
    {
    }

protected:
    void transform(Chunk & chunk) override
    {
        try
        {
            Transform::transform(chunk);
        }
        catch (...)
        {
            failed->store(true);
            throw;
        }
    }

private:
    std::shared_ptr<std::atomic<bool>> failed;
};

/// Bound on the recursion depth of `listFilesWithRegexpMatchingImpl`.
constexpr size_t MAX_LIST_FILES_RECURSION_DEPTH = 1000;

/// Collapses runs of `/`, leaving `.` and `..` as written: redundant separators are the only
/// part of a path's spelling that no filesystem lookup depends on. A `..` resolves against the
/// target of a preceding symlink, not against that symlink's parent, so dropping one lexically
/// can name a different file. The root name is kept as written: on Windows the leading `//` of a
/// UNC path (`//server/share/...`) names the network share, and collapsing it would name a path on
/// the current drive instead. On POSIX the root name is always empty.
std::string collapseRedundantSeparators(const std::string & path)
{
    std::string root_name = pathToGenericString(pathFromString(path).root_name());
    if (!path.starts_with(root_name))
        root_name.clear();

    std::string result = root_name;
    result.reserve(path.size());
    for (char c : std::string_view(path).substr(root_name.size()))
    {
        if (c == '/' && !result.empty() && result.back() == '/')
            continue;
        result.push_back(c);
    }
    return result;
}

/// True when the glob pattern contains a path component equal to exactly `**` (the recursive
/// globstar that matches any number of directory levels). Finite components such as `a**` or
/// `**.txt` must NOT count: those are ordinary single-level globs, not recursive descents.
bool patternHasGlobstarSegment(const std::string & pattern)
{
    for (const auto & segment : pathFromString(pattern))
        if (segment == "**")
            return true;
    return false;
}

bool hasDotDotSegment(const std::string & path)
{
    for (const auto & segment : pathFromString(path))
        if (segment == "..")
            return true;
    return false;
}

/// How many levels above where `pattern` starts its `..` segments can reach: every other segment except `**` descends one.
size_t dotDotClimb(const std::string & pattern)
{
    ssize_t depth = 0;
    ssize_t lowest = 0;
    for (const auto & segment : pathFromString(pattern))
    {
        if (segment == "..")
        {
            --depth;
            lowest = std::min(lowest, depth);
        }
        else if (!segment.empty() && segment != "/" && segment != "." && segment != "**")
            ++depth;
    }
    return static_cast<size_t>(-lowest);
}

/// How many levels above two lexically normal directory spellings they first name the same directory.
size_t levelsToCommonDirectory(const std::string & a, const std::string & b)
{
    if (a == b)
        return 0;
    fs::path x = pathFromString(a).parent_path();
    fs::path y = pathFromString(b).parent_path();
    for (size_t level = 1; x.has_relative_path() || y.has_relative_path(); ++level)
    {
        x = x.parent_path();
        y = y.parent_path();
        if (x == y)
            return level;
    }
    return std::numeric_limits<size_t>::max();
}

/// Whether it is impossible to tell if `path` exists, e.g. because its directory cannot be searched or because of a loop
/// of symlinks. The error is returned in `ec`. A too long name is a name of a missing file, see `existsOrFileNameTooLong`.
bool isInaccessible(const fs::path & path, std::error_code & ec, bool * exists = nullptr)
{
    const bool found = fs::exists(path, ec);
    if (exists)
        *exists = found;
    return ec && ec != std::errc::filename_too_long;
}

/// Classifies a filesystem query that failed while a glob was being expanded, at a place that
/// reacts by skipping the path. The codes below mean nothing listable is there; any other error
/// means matching files may exist but could not be read, which must not become missing rows.
void skipUnresolvableOrThrow(const std::error_code & ec, const std::string & path)
{
    if (ec == std::errc::too_many_symbolic_link_levels
        || ec == std::errc::no_such_file_or_directory
        || ec == std::errc::not_a_directory
        || ec == std::errc::filename_too_long)
        return;

    throw fs::filesystem_error("Cannot expand the glob", pathFromString(path), ec);
}

/// One entry of the traversal-pruning set: the lexical directory path that last walked this
/// (canonical directory, remaining pattern) frame, and how many matches that frame's subtree
/// emitted. A later frame pruned against it would have emitted exactly the same ones, so both
/// fields are needed to tell whether pruning hid a genuine second name for a file.
struct VisitedFrame
{
    std::string lexical_dir;
    size_t matches = 0;
    /// The walked directory as spelled (`prefix_without_globs`) and resolved.
    std::string prefix;
    fs::path canonical;
    /// On the walk's stack: arriving here again is a cycle.
    bool walking = false;
    /// The first path below `prefix` that the last walk skipped on an `ELOOP` or `ENAMETOOLONG` caused
    /// by the symlinks or length of `prefix` itself. A name that resolves it walks the frame again, and
    /// that walk may leave a deeper path unresolved for a further name. Retries stay finite because a
    /// frame is never entered while it is `walking`, so no frame appears twice on the walk's stack.
    std::optional<std::string> unresolved;
    /// The `PruningState::skipped_paths` the last walk recorded.
    size_t skipped_begin = 0;
    size_t skipped_end = 0;
    /// `matches` at the start of each retry, in order.
    VectorWithMemoryTracking<size_t> matches_before_retries;
    /// The fewest levels above `prefix` that the `..` of a match of the current walk reach. Another spelling
    /// of the directory returns the same path for such a match only if both spellings are equal that far up.
    size_t min_match_climb = std::numeric_limits<size_t>::max();
    /// `lexical_dir` and `min_match_climb` of each walk before the current one, in order.
    VectorWithMemoryTracking<std::pair<std::string, size_t>> earlier_walks;
};

/// State the traversal pruning carries across one expanded pattern.
struct PruningState
{
    /// Frames the walk has entered, keyed by (canonical directory, remaining pattern).
    UnorderedMapWithMemoryTracking<std::string, VisitedFrame> visited_frames;
    /// The frames currently on the walk's stack. A match belongs to all of them, because a frame
    /// pruned against any one of them would have re-walked that whole subtree. Pointers into
    /// `visited_frames` stay valid across its rehashing, which is what makes them safe to hold.
    VectorWithMemoryTracking<VisitedFrame *> active_frames;
    /// Frames pruned because another frame reached the same place under a different lexical path.
    /// Whether that hid a real second name depends on how many matches the claiming frame ends up
    /// with, so the answer is deferred until the walk is over and every count is final. Deciding
    /// at the collision instead would read a count that is not yet final whenever the collision
    /// comes from inside the claiming frame's own subtree, which is what an ancestor loop is: the
    /// loop can re-enter the root before the root has matched anything. A collision before one of
    /// the frame's retries counts only the matches from before that retry: the pruned name has more
    /// symlinks than the retry's name.
    struct Collision
    {
        const VisitedFrame * frame = nullptr;
        /// How many retries the frame had at the time.
        size_t retries = 0;
        /// The pruned spelling's `lexical_dir` when `..` are folded, else empty: every match is then another path.
        std::string pruned_dir;
    };
    VectorWithMemoryTracking<Collision> pending_collisions;

    /// What a path skipped on `ELOOP` or `ENAMETOOLONG` would have added to the result. The walk fails at the end
    /// unless another name found it, or a later walk of `frame` superseded the skip.
    struct SkippedPath
    {
        std::error_code ec;
        std::string path;
        const VisitedFrame * frame = nullptr;
        size_t walk = 0;
        /// A key of `visited_frames` (`listed_tails` if `is_tail`) for a directory that is walked further, of
        /// `matched_paths` for a match, or empty when neither can tell.
        bool is_walk = false;
        std::string key;
        bool found = false;
        bool is_tail = false;
    };
    VectorWithMemoryTracking<SkippedPath> skipped_paths;
    /// (canonical directory, remaining pattern) of every directory a bounded tail below a `**` has listed.
    UnorderedSetWithMemoryTracking<std::string> listed_tails;
    /// The pattern has a `..` segment and ends in a name without globs, which the exact-match branch returns with
    /// the `..` folded lexically.
    bool folds_dot_dot = false;
};

/// Whether walking `pattern` from a directory spelled `spelling` returns files that depend on the spelling, not only on
/// where it resolves: a folded `..` that reaches above the directory, or one in the spelling itself.
bool foldsAgainstSpelling(const PruningState & pruning, const std::string & spelling, const std::string & pattern)
{
    return pruning.folds_dot_dot && (dotDotClimb(pattern) > 0 || hasDotDotSegment(spelling));
}

/// What a path that `notePathLimitSkip` records adds to the result if it resolves to a directory or a file.
enum class SkippedYield : uint8_t
{
    None,
    Match,
    /// The directory is walked with the `walk_suffix` of the call.
    Walk,
    /// Not recorded anywhere a later lookup can find.
    Unknown,
};

/// Records an `ELOOP` or `ENAMETOOLONG` on `path` in the frames being walked, unless no name for them
/// can do better: a loop that also fails from the innermost canonical directory, or a directory walked
/// with `walk_suffix` that is on the stack or left nothing unresolved.
void notePathLimitSkip(
    const std::error_code & ec, const std::string & path, const std::string * walk_suffix, PruningState & pruning,
    SkippedYield if_directory = SkippedYield::None, SkippedYield if_file = SkippedYield::None)
{
    const bool symlink_limit = ec == std::errc::too_many_symbolic_link_levels;
    if ((!symlink_limit && ec != std::errc::filename_too_long) || pruning.active_frames.empty()
        || !path.starts_with(pruning.active_frames.back()->prefix))
        return;

    const VisitedFrame & innermost = *pruning.active_frames.back();
    std::string tail = path.substr(innermost.prefix.size());
    tail.erase(0, tail.find_first_not_of('/'));
    std::error_code target_ec;
    const fs::path target = fs::canonical(innermost.canonical / pathFromString(tail), target_ec);
    if (symlink_limit && target_ec == std::errc::too_many_symbolic_link_levels)
        return;
    std::string walk_key;
    std::error_code walk_ec;
    bool walk_is_tail = false;
    bool walk_is_match = false;
    if (!target_ec && walk_suffix)
    {
        /// The literal components before the first glob of `walk_suffix` are part of the walked frame's directory.
        const size_t first_glob = walk_suffix->find_first_of("*?{");
        const size_t literal_end = walk_suffix->substr(0, first_glob).rfind('/');
        const fs::path walked = literal_end ? fs::canonical(target / pathFromString(walk_suffix->substr(1, literal_end)), walk_ec) : target;
        /// No other name is known to return what a walk folded against its own spelling would.
        const bool spelled = foldsAgainstSpelling(pruning, path + walk_suffix->substr(0, literal_end), walk_suffix->substr(literal_end));
        if (!walk_ec && !spelled && first_glob == std::string::npos)
        {
            /// A suffix without globs names one file, under the key `add_matched_path` gives it.
            (void)fs::canonical(target / pathFromString(walk_suffix->substr(1)), walk_ec);
            if (!walk_ec)
                walk_key = pathToGenericString(walked / pathFromString(walk_suffix->substr(literal_end + 1)));
            walk_is_match = true;
        }
        else if (!walk_ec && !spelled)
        {
            const std::string remaining = walk_suffix->substr(literal_end);
            walk_key = pathToGenericString(walked) + '\0' + remaining;
            walk_is_tail = !patternHasGlobstarSegment(remaining);
            bool returned = false;
            if (walk_is_tail)
                returned = pruning.listed_tails.contains(walk_key);
            else if (const auto visited = pruning.visited_frames.find(walk_key); visited != pruning.visited_frames.end())
                returned = visited->second.walking || !visited->second.unresolved;
            if (returned)
                return;
        }
    }

    SkippedYield yield = if_file;
    if (target_ec == std::errc::no_such_file_or_directory || target_ec == std::errc::not_a_directory)
        yield = SkippedYield::None;
    else if (if_directory != if_file)
    {
        std::error_code type_ec;
        const bool is_directory = !target_ec && fs::is_directory(target, type_ec);
        yield = target_ec || type_ec ? SkippedYield::Unknown : (is_directory ? if_directory : if_file);
    }
    if (yield == SkippedYield::Walk && (walk_ec == std::errc::no_such_file_or_directory || walk_ec == std::errc::not_a_directory))
        yield = SkippedYield::None;
    if (yield != SkippedYield::None)
    {
        PruningState::SkippedPath skipped{ec, path, &innermost, innermost.matches_before_retries.size(), false, {}, false};
        if (yield == SkippedYield::Walk && !walk_key.empty())
        {
            skipped.is_walk = !walk_is_match;
            skipped.is_tail = walk_is_tail;
            skipped.key = std::move(walk_key);
        }
        else if (yield == SkippedYield::Match)
        {
            /// The key `add_matched_path` gives the match under any name: resolved parent, final component as written.
            /// Folding the tail against `innermost.canonical` mirrors the returned path only if the prefix has no `..`.
            const fs::path normal_tail = pathFromString(tail).lexically_normal();
            std::error_code parent_ec;
            const fs::path parent = fs::canonical(innermost.canonical / normal_tail.parent_path(), parent_ec);
            if (!parent_ec && normal_tail.has_filename() && *normal_tail.begin() != ".." && !hasDotDotSegment(innermost.prefix))
                skipped.key = pathToGenericString(parent / normal_tail.filename());
        }
        pruning.skipped_paths.push_back(std::move(skipped));
    }

    for (auto * frame : pruning.active_frames)
        if (!frame->unresolved)
            frame->unresolved = path.substr(frame->prefix.size());
}

/// Whether a skip still counts and no other name has returned what it would have.
bool isMissing(
    PruningState::SkippedPath & skipped, const PruningState & pruning,
    const UnorderedMapWithMemoryTracking<std::string, size_t> & matched_paths)
{
    if (skipped.walk != skipped.frame->matches_before_retries.size())
        return false;
    if (!skipped.found && !skipped.key.empty())
    {
        if (!skipped.is_walk)
            skipped.found = matched_paths.contains(skipped.key);
        else
            skipped.found = skipped.is_tail ? pruning.listed_tails.contains(skipped.key) : pruning.visited_frames.contains(skipped.key);
    }
    return !skipped.found;
}

/// Whether `prefix`, another name for the frame's directory, resolves what its last walk could not: the
/// first path it left unresolved, or any skip below it that is still missing or leads into an incomplete frame.
bool resolvesUnresolved(
    const VisitedFrame & frame, const std::string & prefix, PruningState & pruning,
    const UnorderedMapWithMemoryTracking<std::string, size_t> & matched_paths)
{
    if (!frame.unresolved)
        return false;
    auto resolves = [](const std::string & path)
    {
        std::error_code ec;
        (void)fs::status(pathFromString(path), ec);
        if (ec)
            skipUnresolvableOrThrow(ec, path);
        return !ec;
    };
    auto into_incomplete_frame = [&](const PruningState::SkippedPath & skipped)
    {
        if (!skipped.is_walk || skipped.is_tail || skipped.walk != skipped.frame->matches_before_retries.size())
            return false;
        const auto target = pruning.visited_frames.find(skipped.key);
        return target != pruning.visited_frames.end() && !target->second.walking && target->second.unresolved.has_value();
    };
    if (resolves(prefix + *frame.unresolved))
        return true;
    for (size_t i = frame.skipped_begin; i < frame.skipped_end; ++i)
    {
        auto & skipped = pruning.skipped_paths[i];
        if ((isMissing(skipped, pruning, matched_paths) || into_incomplete_frame(skipped))
            && resolves(prefix + skipped.path.substr(frame.prefix.size())))
            return true;
    }
    return false;
}

/// Recursive directory listing with matched paths as a result.
/// Have the same method in StorageHDFS.
void listFilesWithRegexpMatchingImpl(
    const std::string & path_for_ls,
    const std::string & for_match,
    size_t & total_bytes_to_read,
    std::vector<std::string> & result,
    UnorderedMapWithMemoryTracking<std::string, size_t> & matched_paths,
    bool recursive,
    size_t depth,
    PruningState & pruning,
    bool deduplicate_by_canonical_path,
    bool & collapsed_a_match)
{
    if (depth > MAX_LIST_FILES_RECURSION_DEPTH)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "Maximum recursion depth ({}) exceeded while listing files for pattern '{}'.",
            MAX_LIST_FILES_RECURSION_DEPTH, for_match);

    /// On systems with small stacks (e.g., Musl) the depth cap above is not enough on its own,
    /// because each recursion frame can be large. Probe the remaining stack periodically.
    if (depth % 16 == 0)
        checkStackSize();

    /// Set when this invocation claimed a frame, so the stack is popped on every exit from here.
    bool frame_pushed = false;
    SCOPE_EXIT({
        if (frame_pushed)
        {
            pruning.active_frames.back()->walking = false;
            pruning.active_frames.back()->skipped_end = pruning.skipped_paths.size();
            pruning.active_frames.pop_back();
        }
    });

    /// Appends a matched path to the result and counts its bytes, deduplicating by its
    /// normalized form. Adjacent globstars (e.g. `**/**/*.tsv`) can reach the same filesystem
    /// entry through both the zero-level branch and the recursive descent, so without this
    /// guard the query would return duplicate rows and double-count `total_bytes_to_read`.
    /// The returned path is collapsed so that one file is named by one path whichever branch
    /// matched it: the prefixes below can end up with a doubled separator, and
    /// `fs::directory_iterator` preserves the spelling it is handed.
    /// `parent_canonical_hint` lets a caller that has already resolved this path's parent pass the
    /// result in, so the same directory is not resolved twice for one match.
    /// `unfolded` is `path` as spelled before its `..` were folded.
    auto add_matched_path = [&](const std::string & path, size_t bytes, const fs::path * parent_canonical_hint = nullptr,
                                const std::string * unfolded = nullptr)
    {
        /// Resolve the PARENT but keep the final component as written: an ancestor-aliasing
        /// symlink gives one file several lexical paths, while a symlink TO a file is a distinct
        /// name the pattern selected and must stay its own row. Lexical form if it cannot resolve.
        std::string dedup_key;
        if (!deduplicate_by_canonical_path)
        {
            dedup_key = pathToGenericString(pathFromString(path).lexically_normal());
        }
        else
        {
            const fs::path as_path = pathFromString(path);
            if (parent_canonical_hint)
            {
                dedup_key = pathToGenericString(*parent_canonical_hint / as_path.filename());
            }
            else
            {
                std::error_code canon_ec;
                const auto parent_canonical = fs::canonical(as_path.parent_path(), canon_ec);
                if (canon_ec)
                    dedup_key = pathToGenericString(as_path.lexically_normal());
                else
                    dedup_key = pathToGenericString(parent_canonical / as_path.filename());
            }
        }
        const auto [returned, inserted] = matched_paths.try_emplace(std::move(dedup_key), result.size());
        if (inserted)
        {
            total_bytes_to_read += bytes;
            result.push_back(collapseRedundantSeparators(path));
            for (auto * frame : pruning.active_frames)
            {
                ++frame->matches;
                frame->min_match_climb = std::min(frame->min_match_climb,
                    unfolded && unfolded->starts_with(frame->prefix) ? dotDotClimb(unfolded->substr(frame->prefix.size())) : 0);
            }
        }
        else if (pathFromString(result[returned->second]).lexically_normal() != pathFromString(path).lexically_normal())
        {
            /// Another path to a file already returned. The read-only guard on writes counts the
            /// paths the pattern selected, so it has to know; the same path reached twice is not one.
            collapsed_a_match = true;
        }
    };

    const size_t first_glob_pos = for_match.find_first_of("*?{");

    if (first_glob_pos == std::string::npos)
    {
        /// We use fs::canonical to resolve the canonical path and check if the file does exists
        /// but the result path will be fs::absolute.
        /// Otherwise it will not allow to work with symlinks in `user_files_path` directory.
        /// It is the existence check that skips a suffix that does not resolve, classified like the
        /// other filesystem queries of the walk: a missing file is no match, but an error such as
        /// `EACCES` on a component means the file may exist and could not be read. The WHOLE
        /// candidate is resolved rather than only its parent: a `..` behind a symlink can make the
        /// raw path resolve while the normalized path below names a missing lexical sibling, and
        /// that sibling must still be returned so the reader reports it as absent instead of
        /// silently skipping.
        const std::string candidate = path_for_ls + for_match;
        std::error_code canon_ec;
        (void)fs::canonical(pathFromString(candidate), canon_ec);
        if (canon_ec)
        {
            /// A directory the walk entered but cannot search is skipped, as listing it does below.
            if (canon_ec == std::errc::permission_denied && 0 != ::access(path_for_ls.c_str(), X_OK))
                return;
            skipUnresolvableOrThrow(canon_ec, candidate);
            notePathLimitSkip(canon_ec, candidate, nullptr, pruning, SkippedYield::Match, SkippedYield::Match);
            return;
        }
        /// `checkCreationIsAllowed` normalizes its own copy of this path, so a `..` must not
        /// survive here: the check and the reader would name different files.
        const fs::path absolute_path = fs::absolute(pathFromString(candidate)).lexically_normal();
        /// This exact-match branch is reached for suffixes without globs, including the
        /// zero-level `**/` case (e.g. `data/**/file.txt` matching `data/file.txt`). The file
        /// is returned and read, so its bytes must be counted towards `total_bytes_to_read`
        /// for progress reporting. `fs::file_size` errors for non-regular targets (e.g. a
        /// directory); in that case keep the byte count at zero but still return the path.
        std::error_code size_ec;
        const size_t file_size = fs::file_size(absolute_path, size_ec);
        /// `realpath` can resolve a path the kernel refuses: a spelling over `PATH_MAX`, or one symlink more on macOS.
        if (!pruning.active_frames.empty()
            && (size_ec == std::errc::too_many_symbolic_link_levels || size_ec == std::errc::filename_too_long))
        {
            notePathLimitSkip(size_ec, candidate, nullptr, pruning, SkippedYield::Match, SkippedYield::Match);
            return;
        }
        add_matched_path(pathToGenericString(absolute_path), size_ec ? 0 : file_size, nullptr, pruning.folds_dot_dot ? &candidate : nullptr);
        return;
    }

    const size_t end_of_path_without_globs = for_match.substr(0, first_glob_pos).rfind('/');
    const std::string suffix_with_globs = for_match.substr(end_of_path_without_globs);   /// begin with '/'

    const size_t next_slash_after_glob_pos = suffix_with_globs.find('/', 1);

    const std::string current_glob = suffix_with_globs.substr(0, next_slash_after_glob_pos);

    auto regexp = makeRegexpPatternFromGlobs(current_glob);

    re2::RE2 matcher(regexp);
    if (!matcher.ok())
        throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
            "Cannot compile regex from glob ({}): {}", for_match, matcher.error());

    bool skip_regex = current_glob == "/*";
    if (!recursive)
        recursive = current_glob == "/**" ;

    const std::string prefix_without_globs = path_for_ls + for_match.substr(1, end_of_path_without_globs);
    const bool walks_frame = patternHasGlobstarSegment(suffix_with_globs);

    /// Use the `std::error_code` overload: a path that fails to resolve (`ELOOP`, dangling
    /// symlink, a component over `NAME_MAX`) is skipped instead of surfacing the raw
    /// `filesystem_error` exception. This matches the existing skip semantics of
    /// `it.increment(ec)` below for individual entries.
    std::error_code prefix_exists_ec;
    const bool prefix_exists = fs::exists(pathFromString(prefix_without_globs), prefix_exists_ec);
    if (prefix_exists_ec)
    {
        /// A subdirectory found while listing a readable directory that cannot be searched is skipped,
        /// as listing it would be; its parent is the one that denies access.
        if (prefix_exists_ec == std::errc::permission_denied && depth > 0 && prefix_without_globs == path_for_ls)
            return;
        skipUnresolvableOrThrow(prefix_exists_ec, prefix_without_globs);
        notePathLimitSkip(prefix_exists_ec, prefix_without_globs, &suffix_with_globs, pruning, SkippedYield::Walk);
    }
    if (!prefix_exists)
        return;

    /// The frame key below and every entry the loop emits name this same directory, so one
    /// resolution serves them all. Null means it does not resolve: a skip for the frame key,
    /// the lexical fallback for a match.
    std::optional<fs::path> dir_canonical;
    bool dir_canonical_attempted = false;
    auto dir_canonical_hint = [&]() -> const fs::path *
    {
        if (!dir_canonical_attempted)
        {
            dir_canonical_attempted = true;
            std::error_code canon_ec;
            auto canonical_path = fs::canonical(pathFromString(prefix_without_globs), canon_ec);
            if (canon_ec)
            {
                skipUnresolvableOrThrow(canon_ec, prefix_without_globs);
                notePathLimitSkip(canon_ec, prefix_without_globs, walks_frame ? &suffix_with_globs : nullptr, pruning,
                                  walks_frame ? SkippedYield::Walk : SkippedYield::None);
            }
            else
                dir_canonical = std::move(canonical_path);
        }
        return dir_canonical ? &*dir_canonical : nullptr;
    };

    /// A frame is (canonical directory, remaining pattern), which is the whole state of the walk,
    /// so a repeated pair can only redo what its claimant already does. The directory alone is NOT
    /// a sufficient key: `**` also matches zero levels, so re-entering with a SHORTER suffix is new
    /// work that can reach files no other path reaches.
    ///
    /// Only frames whose remaining pattern still holds a whole-segment `**` are tracked, since a
    /// bounded finite tail cannot recurse without end and may legitimately reach a file through an
    /// ancestor symlink.
    ///
    /// This prunes TRAVERSAL, which is separate from the output deduplication in
    /// `add_matched_path`: that filters rows, this stops the repeated visit happening at all.
    if (walks_frame)
    {
        const fs::path * prefix_canonical_ptr = dir_canonical_hint();
        if (!prefix_canonical_ptr)
            return; /// Dangling/inaccessible: mirror the pre-existing `it.increment(ec)` skip semantics.
        const fs::path & prefix_canonical = *prefix_canonical_ptr;
        /// Key on `suffix_with_globs` rather than `for_match`: `for_match` still carries the
        /// literal prefix that `prefix_without_globs` has already consumed, so the same walk
        /// state would get different keys depending on how much literal text the caller passed
        /// down (the outer frame sees `/root/**/*.txt` where a re-entry sees `/**/*.txt`) and the
        /// ancestor subtree would be rescanned once per loop instead of being pruned.
        /// `\0` cannot occur in a path or a pattern, so it is an unambiguous separator.
        std::string frame_key = pathToGenericString(prefix_canonical) + '\0' + suffix_with_globs;
        const std::string lexical_dir = pathToGenericString(pathFromString(prefix_without_globs).lexically_normal());
        if (foldsAgainstSpelling(pruning, prefix_without_globs, suffix_with_globs))
        {
            /// Also where the spelling leads: the lexical directory and each ancestor a `..` of the suffix can climb to.
            fs::path ancestor = pathFromString(lexical_dir).parent_path();
            const size_t climb = dotDotClimb(suffix_with_globs);
            for (size_t level = 0; level <= climb; ++level, ancestor = ancestor.parent_path())
            {
                std::error_code ancestor_ec;
                const fs::path resolved = fs::canonical(ancestor, ancestor_ec);
                frame_key += '\0';
                frame_key += pathToGenericString(ancestor_ec ? ancestor : resolved);
            }
        }
        const auto [claimed, is_new] = pruning.visited_frames.try_emplace(frame_key);
        VisitedFrame & frame = claimed->second;
        if (!is_new
            && (frame.walking || frame.lexical_dir == lexical_dir
                || !resolvesUnresolved(frame, prefix_without_globs, pruning, matched_paths)))
        {
            /// Pruning happens before any match is emitted, so a pruned frame can never reach
            /// `add_matched_path` to report that two paths named one file. Record it here instead,
            /// but only when it arrived by a DIFFERENT lexical directory path than the one that
            /// claimed the frame: that is a second name for the same place, whereas re-entering
            /// under the SAME path is a globstar re-applying at one directory and is not a second
            /// name. Whether the pruned frame would have matched anything is decided after the
            /// walk, because the claiming frame may still be finding matches right now.
            if (frame.lexical_dir != lexical_dir)
                pruning.pending_collisions.push_back(
                    {&frame, frame.matches_before_retries.size(), pruning.folds_dot_dot ? lexical_dir : std::string{}});
            /// What the frame could not resolve is also unresolved under the frames reaching it now.
            if (!frame.walking && frame.unresolved)
                notePathLimitSkip(std::make_error_code(std::errc::too_many_symbolic_link_levels),
                                     prefix_without_globs + *frame.unresolved, nullptr, pruning);
            return; /// This directory has already been walked with this remaining pattern.
        }
        if (!is_new)
        {
            frame.matches_before_retries.push_back(frame.matches);
            frame.earlier_walks.emplace_back(std::move(frame.lexical_dir), frame.min_match_climb);
            frame.min_match_climb = std::numeric_limits<size_t>::max();
        }
        frame.lexical_dir = lexical_dir;
        frame.prefix = prefix_without_globs;
        frame.canonical = prefix_canonical;
        frame.unresolved.reset();
        frame.skipped_begin = frame.skipped_end = pruning.skipped_paths.size();
        /// This frame owns everything its subtree matches, so keep it on the stack until the
        /// subtree is done. Ancestors stay on the stack too: a frame pruned against an ancestor
        /// would have re-walked this subtree as well.
        frame.walking = true;
        pruning.active_frames.push_back(&frame);
        frame_pushed = true;
    }

    const bool looking_for_directory = next_slash_after_glob_pos != std::string::npos;

    /// `**/` matches zero or more directory components, so it must also match the current
    /// directory (zero levels). Apply the remaining suffix to `prefix_without_globs` itself,
    /// in addition to the recursive descent into subdirectories performed by the loop below.
    /// The descent below covers one or more directory levels, so this call must not recurse
    /// (`recursive` is `false`) to avoid producing the same results twice.
    if (current_glob == "/**" && looking_for_directory)
        listFilesWithRegexpMatchingImpl(prefix_without_globs + "/", suffix_with_globs.substr(next_slash_after_glob_pos),
                                        total_bytes_to_read, result, matched_paths, false, depth + 1,
                                        pruning, deduplicate_by_canonical_path, collapsed_a_match);

    /// One subdirectory to descend into: where to list, the pattern left to match there, and
    /// whether that descent may recurse further.
    struct Descent
    {
        std::string path_for_ls;
        std::string pattern;
        bool recursive = false;

        bool operator<(const Descent & other) const { return path_for_ls < other.path_for_ls; }
    };

    /// Subdirectories to descend into, collected while listing below and walked in sorted order
    /// afterwards instead of in the order `fs::directory_iterator` hands them over.
    ///
    /// `readdir` order is a property of the filesystem, not of the names: measured over identical
    /// name sets, ext4 and tmpfs return a hash order while XFS returns creation order. The frame
    /// pruning above keeps the FIRST lexical spelling that reaches a given canonical directory, so
    /// with two sibling symlinks naming one directory (`root/aliasA` and `root/aliasB` both naming
    /// `root/target`) an unsorted descent would let the filesystem pick which spelling survives,
    /// and a `_path` predicate applied later in `StorageFileSource::FilesIterator` would then match
    /// or not depending on that. Sorting fixes the representative to the lexicographically smallest
    /// spelling on every filesystem, which is the property `_path` filtering needs.
    ///
    /// Only DIRECTORY entries are buffered, so this costs the number of subdirectories of one
    /// level rather than its number of files: a directory holding many files still streams them.
    /// File matches keep being emitted while listing, so they precede this level's descents in
    /// `result`; that only orders rows, which no caller relies on.
    VectorWithMemoryTracking<Descent> descents;

    const fs::directory_iterator end;
    std::error_code ec;
    for (fs::directory_iterator it(pathFromString(prefix_without_globs), ec); it != end; it.increment(ec))
    {
        if (ec)
        {
            /// Stop listing, but still walk what was already listed: the entries before the error
            /// were descended right away before the descents below were deferred to one sorted
            /// pass, and dropping them now would lose their matches.
            break;
        }

        const std::string full_path = pathToGenericString(it->path());
        const size_t last_slash = full_path.rfind('/');
        const String file_name = full_path.substr(last_slash);

        /// Use the `std::error_code` overload of `is_directory`: a directory entry that
        /// fails to resolve (`ELOOP` on a mutual symlink cycle `a -> b, b -> a`, dangling
        /// symlink) is skipped instead of surfacing the raw `filesystem_error` exception.
        /// The throwing overload would otherwise abort the entire glob expansion before the
        /// canonical-stack guard above could prune the entry.
        std::error_code is_dir_ec;
        const bool is_directory = it->is_directory(is_dir_ec);
        if (is_dir_ec)
        {
            /// An entry of a readable directory that cannot be searched cannot be resolved, which is that directory's denial.
            if (is_dir_ec == std::errc::permission_denied && 0 != ::access(prefix_without_globs.c_str(), X_OK))
                continue;
            skipUnresolvableOrThrow(is_dir_ec, full_path);
            /// Only an entry this level can select may hide a match.
            if (recursive || skip_regex || re2::RE2::FullMatch(file_name, matcher))
            {
                const std::string rest = looking_for_directory ? suffix_with_globs.substr(next_slash_after_glob_pos) : "";
                const std::string * walk_suffix = recursive ? &suffix_with_globs : (looking_for_directory ? &rest : nullptr);
                notePathLimitSkip(is_dir_ec, full_path, walk_suffix, pruning, walk_suffix ? SkippedYield::Walk : SkippedYield::None,
                                  looking_for_directory ? SkippedYield::None : SkippedYield::Match);
            }
            continue;
        }

        /// Condition is_directory means what kind of path is it in current iteration of ls
        if (!is_directory && !looking_for_directory)
        {
            if (skip_regex || re2::RE2::FullMatch(file_name, matcher))
            {
                const size_t file_size = it->file_size(ec);
                if (ec)
                {
                    notePathLimitSkip(ec, full_path, nullptr, pruning, SkippedYield::Match, SkippedYield::Match);
                    ec.clear();
                    continue;
                }

                add_matched_path(pathToGenericString(it->path()), file_size,
                                 deduplicate_by_canonical_path ? dir_canonical_hint() : nullptr);
            }
        }
        else if (is_directory)
        {
            if (recursive)
            {
                /// A `**` with a suffix descends carrying the WHOLE `**/...` pattern, so the
                /// globstar keeps matching at every depth; the zero-level branch above covers the
                /// current level. A trailing `**` keeps re-applying `current_glob`.
                const std::string descent_pattern = (current_glob == "/**" && looking_for_directory)
                    ? suffix_with_globs
                    : (looking_for_directory ? suffix_with_globs.substr(next_slash_after_glob_pos) : current_glob);
                descents.push_back({pathToGenericString(it->path() / ""), descent_pattern, recursive});
            }
            else if (looking_for_directory && re2::RE2::FullMatch(file_name, matcher))
                descents.push_back({pathToGenericString(it->path() / ""), suffix_with_globs.substr(next_slash_after_glob_pos), false});
        }
    }

    if (!walks_frame && !ec && !pruning.active_frames.empty())
    {
        const VisitedFrame & innermost = *pruning.active_frames.back();
        const bool frame_directory = prefix_without_globs.starts_with(innermost.prefix)
            && prefix_without_globs.find_first_not_of('/', innermost.prefix.size()) == std::string::npos;
        const fs::path * listed = frame_directory ? &innermost.canonical : dir_canonical_hint();
        if (listed)
            pruning.listed_tails.insert(pathToGenericString(*listed) + '\0' + suffix_with_globs);
    }

    std::sort(descents.begin(), descents.end());

    for (const auto & descent : descents)
        listFilesWithRegexpMatchingImpl(descent.path_for_ls, descent.pattern,
                                        total_bytes_to_read, result, matched_paths, descent.recursive, depth + 1,
                                        pruning, deduplicate_by_canonical_path, collapsed_a_match);
}

std::vector<std::string> listFilesWithRegexpMatching(
    const std::string & for_match,
    size_t & total_bytes_to_read,
    bool & collapsed_a_match,
    bool keep_inaccessible_files)
{
    std::vector<std::string> result;

    Strings for_match_paths_expanded = expandSelectionGlob(for_match);

    for (const auto & for_match_expanded : for_match_paths_expanded)
    {
        /// An alternative without globs, as in `{a,b}.csv`, names a single file, like a path that is not a pattern.
        if (keep_inaccessible_files && for_match_expanded.find_first_of("*?{") == std::string::npos)
        {
            std::error_code ec;
            const fs::path path = pathFromString(for_match_expanded).lexically_normal();
            if (isInaccessible(path, ec))
            {
                result.push_back(pathToGenericString(path));
                continue;
            }
        }

        /// Tracks the normalized form of every matched path so that adjacent globstars such as
        /// `**/**/*.tsv` do not emit the same filesystem entry more than once. The map is scoped
        /// to a single expanded pattern on purpose: independent brace-expanded alternatives
        /// (e.g. `{top,top}.tsv` or `{a*,*}`) keep their pre-existing behavior of reading the
        /// same concrete file once per alternative, rather than being silently collapsed.
        /// Each key maps to the index of the path returned for it in `result`.
        UnorderedMapWithMemoryTracking<std::string, size_t> matched_paths;

        /// Records the (canonical directory, remaining pattern) frames the walk has already
        /// entered, so a symlink cycle or an aliased directory is not walked twice. Scoped per
        /// expanded pattern for the same reason as `matched_paths`, which also keeps sibling
        /// brace-expansion alternatives independent. Only frames whose remaining pattern still has
        /// a whole-segment `**` are recorded, i.e. those that can still recurse without bound (see
        /// `patternHasGlobstarSegment` inside `listFilesWithRegexpMatchingImpl`).
        PruningState pruning;
        pruning.folds_dot_dot = hasDotDotSegment(for_match_expanded)
            && pathToGenericString(pathFromString(for_match_expanded).filename()).find_first_of("*?{") == std::string::npos;

        /// Deduplicate by canonical path only for a `**` expansion, where the recursive descent
        /// can re-enter one directory under many aliases and would otherwise report a file once
        /// per alias. A finite glob can also reach one file through two symlinked directories
        /// (`root/a*/back/*.txt` with two `back` links to the same place), but there it reports
        /// both paths today and must keep doing so: the lexical key is what a finite pattern
        /// selected, and collapsing it would drop a `_file` value a user asked for, exactly as it
        /// would for a plain `*` matching a symlink beside its target.
        const bool deduplicate_by_canonical_path = patternHasGlobstarSegment(for_match_expanded);

        /// The walker lists `path_for_ls` and matches the pattern below it, so start it from the
        /// root of the pattern. On Windows the root carries the drive (`C:/`), which listing from a
        /// bare `/` would drop; on other platforms it is `/` itself.
        String path_for_ls = "/";
        String pattern = for_match_expanded;
        const String root = pathToGenericString(pathFromString(for_match_expanded).root_path());
        if (root.size() > 1 && root.ends_with('/') && pattern.starts_with(root))
        {
            path_for_ls = root;
            pattern = pattern.substr(root.size() - 1);
        }

        listFilesWithRegexpMatchingImpl(path_for_ls, pattern, total_bytes_to_read, result, matched_paths, false, 0,
                                        pruning, deduplicate_by_canonical_path, collapsed_a_match);

        /// A path that failed only because of how it was spelled names files that may still be readable, so,
        /// like any other unreadable path, it fails the glob unless another name returned what it would have.
        for (auto & skipped : pruning.skipped_paths)
            if (isMissing(skipped, pruning, matched_paths))
                throw fs::filesystem_error("Cannot expand the glob", pathFromString(skipped.path), skipped.ec);

        /// Now that every frame's match count is final, decide whether pruning hid a real second
        /// name for a file: a pruned frame would have emitted exactly what its claiming frame did,
        /// so it collapsed something only if a walk the collision counts matched something whose
        /// folded `..` did not climb to where that walk's spelling and the pruned one meet. Deciding here rather
        /// than at the collision keeps the answer independent of the order the walk took.
        for (const auto & collision : pruning.pending_collisions)
        {
            const VisitedFrame & claimed = *collision.frame;
            for (size_t walk = 0; walk <= collision.retries && !collapsed_a_match; ++walk)
            {
                const bool earlier = walk < claimed.earlier_walks.size();
                const std::string & dir = earlier ? claimed.earlier_walks[walk].first : claimed.lexical_dir;
                const size_t climb = earlier ? claimed.earlier_walks[walk].second : claimed.min_match_climb;
                if (climb == std::numeric_limits<size_t>::max())
                    continue;
                if (collision.pruned_dir.empty() || climb < levelsToCommonDirectory(dir, collision.pruned_dir))
                    collapsed_a_match = true;
            }
        }
    }

    return result;
}

std::string getTablePath(const std::string & table_dir_path, const std::string & format_name)
{
    return table_dir_path + "/data." + escapeForFileName(format_name);
}

/// Both db_dir_path and table_path must be converted to absolute paths (in particular, path cannot contain '..').
void checkCreationIsAllowed(
    ContextPtr context_global,
    const std::string & db_dir_path,
    const std::string & table_path,
    bool can_be_directory,
    bool can_be_inaccessible)
{
    if (context_global->getApplicationType() != Context::ApplicationType::SERVER)
        return;

    /// "/dev/null" is allowed for perf testing
    if (!fileOrSymlinkPathStartsWith(table_path, db_dir_path) && table_path != "/dev/null")
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "File `{}` is not inside `{}`", table_path, db_dir_path);

    if (can_be_directory)
    {
        /// The containment is checked above, and the read of the file will fail.
        std::error_code ec;
        if (can_be_inaccessible && isInaccessible(pathFromString(table_path), ec))
            return;

        const bool is_existing_directory = existsOrFileNameTooLong([&]
        {
            const auto table_path_stat = fs::status(pathFromString(table_path));
            return fs::exists(table_path_stat) && fs::is_directory(table_path_stat);
        });
        if (is_existing_directory)
            throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "File {} must not be a directory", table_path);
    }
}

/// Every syscall a path is passed to (`stat`, `open`, `opendir`) stops at the first NUL byte, while the
/// containment checks see the whole value. A path with an embedded NUL therefore addresses a location the
/// checks never look at, so it is rejected before the first filesystem probe. The path is not echoed in the
/// message: it would put the NUL byte into the logs.
void throwIfPathContainsEmbeddedNul(const std::string & path)
{
    if (path.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "File path contains an embedded NUL byte");
}

/// Use this instead of checkCreationIsAllowed for a path that can still carry a `..`.
/// With `can_be_inaccessible`, a file inside `db_dir_path` is allowed even if it is impossible to tell whether it is a directory.
void checkCreationIsAllowedResolvingDotDot(
    ContextPtr context_global,
    const std::string & db_dir_path,
    const std::string & path,
    bool can_be_directory,
    bool can_be_inaccessible = false)
{
    /// The resolver below canonicalizes the head of the path on the filesystem.
    throwIfPathContainsEmbeddedNul(path);

    std::error_code ec;
    const fs::path checked_path = resolveDotDotForContainmentCheck(pathFromString(path), ec);
    if (ec)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Cannot check whether file `{}` is inside `{}`: {}",
            path, db_dir_path, ec.message());

    checkCreationIsAllowed(context_global, db_dir_path, pathToGenericString(checked_path), can_be_directory, can_be_inaccessible);
}

/// Finds files matching a specified pattern with globs.
Strings getPathsList(const String & path_with_globs, const String & user_files_path, const ContextPtr & context, size_t & total_bytes_to_read, bool & collapsed_a_match)
{
    /// The listing below stats the path and expands its globs on the filesystem before the matched paths
    /// are checked for containment in `user_files_path`, so the path must be rejected here, not there.
    throwIfPathContainsEmbeddedNul(path_with_globs);

    fs::path user_files_absolute_path = fs::weakly_canonical(pathFromString(user_files_path));
    fs::path fs_pattern = pathFromString(path_with_globs);
    if (fs_pattern.is_relative())
        fs_pattern = user_files_absolute_path / fs_pattern;

    Strings paths;

    /// Do not use fs::canonical or fs::weakly_canonical.
    /// Otherwise it will not allow to work with symlinks in `user_files_path` directory.
    fs::path pattern_path = fs::absolute(fs_pattern).lexically_normal(); /// Normalize path.
    String pattern = pathToGenericString(pattern_path);
    bool can_be_directory = true;

    /// The files that cannot be accessed stay in the list, for the reader to skip them with a warning.
    const bool keep_inaccessible_files = context->getSettingsRef()[Setting::engine_file_skip_failed_data_files];
    std::error_code access_ec;

    if (pattern.contains(PartitionedSink::PARTITION_ID_WILDCARD))
    {
        /// Patterns containing "{_partition_id}" are not used for reading and require special handling for writing
        /// so we don't make a list of files here.
        paths.push_back(pattern);
    }
    else if (pattern.find_first_of("*?{") == std::string::npos)
    {
        if (keep_inaccessible_files && isInaccessible(pattern_path, access_ec))
        {
            paths.push_back(pattern);
        }
        else if (!existsOrFileNameTooLong([&] { return fs::is_directory(pattern_path); }))
        {
            std::error_code error;
            size_t size = fs::file_size(pattern_path, error);
            if (!error)
                total_bytes_to_read += size;

            paths.push_back(pattern);
        }
        else
        {
            /// We list non-directory files under that directory.
            paths = listFilesWithRegexpMatching(pathToGenericString(pattern_path / "*"), total_bytes_to_read, collapsed_a_match, keep_inaccessible_files);
            can_be_directory = false;
        }
    }
    else
    {
        /// We list only non-directory files.
        paths = listFilesWithRegexpMatching(pattern, total_bytes_to_read, collapsed_a_match, keep_inaccessible_files);
        can_be_directory = false;
    }

    for (const auto & path : paths)
    {
        /// Brace expansion runs after the normalization above, so a matched path can still carry a `..`.
        checkCreationIsAllowedResolvingDotDot(context, pathToGenericString(user_files_absolute_path), path, can_be_directory, keep_inaccessible_files);
    }

    return paths;
}

/// Gathers information about one or multiple files located in one or multiple archives.
/// Both parameters `path_to_archive` and `file_in_archive` can contain globs.
StorageFile::ArchiveInfo getArchiveInfo(
    const std::string & path_to_archive,
    const std::string & file_in_archive,
    const std::string & user_files_path,
    const ContextPtr & context,
    size_t & total_bytes_to_read
)
{
    StorageFile::ArchiveInfo archive_info;
    archive_info.path_in_archive = file_in_archive;

    if (file_in_archive.find_first_of("*?{") != std::string::npos)
    {
        auto matcher = std::make_shared<re2::RE2>(makeRegexpPatternFromGlobs(file_in_archive));
        if (!matcher->ok())
            throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
                "Cannot compile regex from glob ({}): {}", file_in_archive, matcher->error());

        archive_info.filter = [matcher, matcher_mutex = std::make_shared<std::mutex>()](const std::string & p) mutable
        {
            std::lock_guard lock(*matcher_mutex);
            return re2::RE2::FullMatch(p, *matcher);
        };
    }

    bool archive_collapsed_a_match = false;
    archive_info.paths_to_archives = getPathsList(path_to_archive, user_files_path, context, total_bytes_to_read, archive_collapsed_a_match);

    return archive_info;
}

std::unique_ptr<ReadBuffer> selectReadBuffer(
    const String & current_path,
    bool use_table_fd,
    int table_fd,
    const struct stat & file_stat,
    ContextPtr context)
{
    auto read_method = context->getSettingsRef()[Setting::storage_file_read_method];

    /// `doSettingsSanityCheckClamp` bounds the setting at apply time for the server and clickhouse-local,
    /// but it does not run for `ApplicationType::CLIENT`, and this code is reachable in clickhouse-client
    /// via `INSERT ... FROM INFILE`. Clamp here as well so that an out-of-range value is not passed
    /// to the allocator.
    size_t read_buffer_size = std::min<UInt64>(context->getSettingsRef()[Setting::max_read_buffer_size], MAX_SANE_READ_BUFFER_SIZE);

    /** Using mmap on server-side is unsafe for the following reasons:
      * - concurrent modifications of a file will result in SIGBUS;
      * - IO error from the device will result in SIGBUS;
      * - recovery from this signal is not feasible even with the usage of siglongjmp,
      *   as it might require stack unwinding from arbitrary place;
      * - arbitrary slowdown due to page fault in arbitrary place in the code is difficult to debug.
      *
      * But we keep this mode for clickhouse-local as it is not so bad for a command line tool.
      */
    if (context->getApplicationType() == Context::ApplicationType::SERVER && read_method == LocalFSReadMethod::mmap)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Using storage_file_read_method=mmap is not safe in server mode. Consider using pread.");

    /// Avoid zero-length mmap: empty regular files still read as empty via `pread`, while
    /// pseudo-files such as `/proc` and `/sys` may report `st_size == 0` despite readable content.
    /// See #69070.
    if (S_ISREG(file_stat.st_mode) && read_method == LocalFSReadMethod::mmap && file_stat.st_size > 0)
    {
        try
        {
            std::unique_ptr<ReadBufferFromFileBase> res;
            if (use_table_fd)
                res = std::make_unique<MMapReadBufferFromFileDescriptor>(table_fd, 0);
            else
                res = std::make_unique<MMapReadBufferFromFile>(current_path, 0);

            ProfileEvents::increment(ProfileEvents::CreatedReadBufferMMap);
            return res;
        }
        catch (const ErrnoException &)
        {
            /// Fallback if mmap is not supported.
            ProfileEvents::increment(ProfileEvents::CreatedReadBufferMMapFailed);
        }
    }

    std::unique_ptr<ReadBufferFromFileBase> res;
    if (S_ISREG(file_stat.st_mode) && (read_method == LocalFSReadMethod::pread || read_method == LocalFSReadMethod::mmap))
    {
        if (use_table_fd)
            res = std::make_unique<ReadBufferFromFileDescriptorPRead>(table_fd, read_buffer_size);
        else
            res = std::make_unique<ReadBufferFromFilePRead>(current_path, read_buffer_size);

        ProfileEvents::increment(ProfileEvents::CreatedReadBufferOrdinary);
    }
    else if (read_method == LocalFSReadMethod::io_uring && !use_table_fd)
    {
#if USE_LIBURING
        auto & reader = getIOUringReaderOrThrow(context);
        res = std::make_unique<AsynchronousReadBufferFromFileWithDescriptorsCache>(
            reader, Priority{}, current_path, read_buffer_size);
#else
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Read method io_uring is only supported in Linux");
#endif
    }
    else
    {
        if (use_table_fd)
            res = std::make_unique<ReadBufferFromFileDescriptor>(table_fd, read_buffer_size);
        else
            res = std::make_unique<ReadBufferFromFile>(current_path, read_buffer_size);

        ProfileEvents::increment(ProfileEvents::CreatedReadBufferOrdinary);
    }
    return res;
}

struct stat getFileStat(const String & current_path, bool use_table_fd, int table_fd, const String & storage_name)
{
    struct stat file_stat{};
    if (use_table_fd)
    {
        /// Check if file descriptor allows random reads (and reading it twice).
        if (0 != fstat(table_fd, &file_stat))
            throw ErrnoException(ErrorCodes::CANNOT_STAT, "Cannot stat table file descriptor, inside {}", storage_name);
    }
    else
    {
        /// Check if file descriptor allows random reads (and reading it twice).
        if (0 != platformStat(current_path, file_stat))
            throw ErrnoException(ErrorCodes::CANNOT_STAT, "Cannot stat file {}", current_path);
    }

    return file_stat;
}

/// Re-reads the version of `path` and reports whether it still produces `expected_token`. Used to
/// bracket a local-file read (once right after opening, once right before trusting the read for
/// the Query Condition Cache) so a rewrite by another writer that lands strictly between the
/// initial version snapshot and either checkpoint is caught instead of silently pinning a
/// mismatched generation.
bool fileCacheVersionTokenStillHolds(const String & path, const String & expected_token)
{
    PlatformFileVersion version;
    return 0 == platformFileVersion(path, version) && computeFileCacheVersionToken(version) == expected_token;
}

/// Whether `buf`, opened by `path`, reads the version `expected_token` of the file. The descriptor is checked, because
/// the path can name another file than the one opened, after a `RENAME_EXCHANGE` or with a cache of opened files.
bool fileCacheVersionTokenHoldsForReadBuffer(const ReadBuffer & buf, const String & path, const String & expected_token)
{
    const ReadBuffer * current = &buf;
    while (const auto * wrapper = dynamic_cast<const ReadBufferWrapperBase *>(current))
        current = &wrapper->getWrappedReadBuffer();

    int fd = -1;
    if (const auto * descriptor_buf = dynamic_cast<const ReadBufferFromFileDescriptor *>(current))
        fd = descriptor_buf->getFD();
    else if (const auto * mmap_buf = dynamic_cast<const MMapReadBufferFromFileDescriptor *>(current))
        fd = mmap_buf->getFD();
    else if (const auto * async_buf = dynamic_cast<const AsynchronousReadBufferFromFileDescriptor *>(current))
        fd = async_buf->getFD();
    /// Every buffer of `selectReadBuffer` has a descriptor.
    if (fd < 0)
        return fileCacheVersionTokenStillHolds(path, expected_token);

    PlatformFileVersion version;
    return 0 == platformFileVersionOfDescriptor(fd, version) && computeFileCacheVersionToken(version) == expected_token;
}

/// Records in the query condition cache that the row groups of a file other than `matched_row_groups`
/// hold no row the condition needs.
void writeQueryConditionCacheEntry(
    const UUID & table_uuid,
    const String & cache_file_key,
    UInt64 condition_hash,
    const String & condition,
    size_t total_row_groups,
    const std::unordered_set<size_t> & matched_row_groups,
    const ContextPtr & context)
{
    MarkRanges unmatched_ranges;
    for (size_t i = 0; i < total_row_groups; ++i)
    {
        if (!matched_row_groups.contains(i))
        {
            if (!unmatched_ranges.empty() && unmatched_ranges.back().end == i)
                unmatched_ranges.back().end++;
            else
                unmatched_ranges.push_back({UInt64(i), UInt64(i + 1)});
        }
    }

    if (unmatched_ranges.empty())
        return;

    if (auto query_condition_cache = context->getQueryConditionCache())
        query_condition_cache->write(
            table_uuid, cache_file_key, condition_hash, condition, unmatched_ranges, total_row_groups, /*has_final_mark=*/false);
}

std::unique_ptr<ReadBuffer> wrapReadBufferWithCompression(std::unique_ptr<ReadBuffer> nested_buffer, CompressionMethod method, const ContextPtr & context)
{
    const auto & file_settings = context->getSettingsRef();
    int zstd_window_log_max = static_cast<int>(file_settings[Setting::zstd_window_log_max]);
    return wrapReadBufferWithCompressionMethod(std::move(nested_buffer), method, zstd_window_log_max, file_settings[Setting::snappy_mode]);
}

std::unique_ptr<ReadBuffer> createReadBuffer(
    const String & current_path,
    const struct stat & file_stat,
    bool use_table_fd,
    int table_fd,
    const String & compression_method,
    ContextPtr context)
{
    CompressionMethod method = {};
    if (use_table_fd)
        method = chooseCompressionMethod("", compression_method);
    else
        method = chooseCompressionMethod(current_path, compression_method);

    std::unique_ptr<ReadBuffer> nested_buffer = selectReadBuffer(current_path, use_table_fd, table_fd, file_stat, context);
    return wrapReadBufferWithCompression(std::move(nested_buffer), method, context);
}

/// Makes `read_buf`, which reads a file inside an archive, decompress it by `method`, like `createReadBuffer` does
/// for a plain file. The archive reader needs its own buffer back to move to the next file (see `IArchiveReader::nextFile`),
/// so that buffer is kept in `archive_entry_buf` and the decompressing buffer only references it.
void decompressArchiveEntryReadBuffer(
    std::unique_ptr<ReadBuffer> & read_buf,
    std::unique_ptr<ReadBuffer> & archive_entry_buf,
    CompressionMethod method,
    const ContextPtr & context)
{
    archive_entry_buf.reset();
    if (!read_buf || method == CompressionMethod::None)
        return;

    archive_entry_buf = std::move(read_buf);
    read_buf = wrapReadBufferWithCompression(wrapReadBufferReference(*archive_entry_buf), method, context);
}

/// Returns the archive reader's own buffer for `read_buf` made by `decompressArchiveEntryReadBuffer`.
std::unique_ptr<ReadBuffer> takeArchiveEntryReadBuffer(std::unique_ptr<ReadBuffer> read_buf, std::unique_ptr<ReadBuffer> & archive_entry_buf)
{
    if (!archive_entry_buf)
        return read_buf;

    read_buf.reset();
    return std::move(archive_entry_buf);
}

/// The schema and row-count cache key of an archive entry. The same entry gives different rows under
/// different member compression methods, so the effective method is part of the key.
std::string getArchiveEntryCacheKey(const std::string & path, std::optional<size_t> position, CompressionMethod method)
{
    /// An entry read without decompression keeps the plain key, so the key of a not compressed entry does not change.
    if (method == CompressionMethod::None)
        return getArchiveEntryKey(path, position);
    return getArchiveEntryKey(fmt::format("{}#compression_method={}", path, toContentEncodingName(method)), position);
}

}

namespace
{
    struct ReadBufferFromFileIterator : public IReadBufferIterator, WithContext
    {
    public:
        ReadBufferFromFileIterator(
            const std::vector<String> & paths_,
            std::optional<String> format_,
            const String & compression_method_,
            const std::optional<FormatSettings> & format_settings_,
            const ContextPtr & context_)
            : WithContext(context_)
            , paths(paths_)
            , format(std::move(format_))
            , compression_method(compression_method_)
            , format_settings(format_settings_)
        {
        }

        Data next() override
        {
            bool is_first = current_index == 0;
            if (is_first)
            {
                /// If format is unknown we iterate through all paths on first iteration and
                /// try to determine format by file name.
                if (!format)
                {
                    for (const auto & path : paths)
                    {
                        auto format_from_path = FormatFactory::instance().tryGetFormatFromFileName(path);
                        /// Use this format only if we have a schema reader for it.
                        if (format_from_path && FormatFactory::instance().checkIfFormatHasAnySchemaReader(*format_from_path))
                        {
                            format = format_from_path;
                            break;
                        }
                    }
                }

                /// For default mode check cached columns for all paths on first iteration.
                /// If we have cached columns, next() won't be called again.
                if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::DEFAULT)
                {
                    if (auto cached_columns = tryGetColumnsFromCache(paths))
                        return {nullptr, cached_columns, format};
                }
            }

            String path;
            struct stat file_stat{};

            do
            {
                if (current_index == paths.size())
                {
                    if (is_first)
                    {
                        if (format)
                            throw Exception(
                                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                                "The table structure cannot be extracted from a {} format file, because all files are empty. You can specify the format manually",
                                *format);

                        throw Exception(
                            ErrorCodes::CANNOT_DETECT_FORMAT,
                            "The data format cannot be detected by the contents of the files, because all files are empty. You can specify table structure manually");
                    }
                    return {nullptr, std::nullopt, std::nullopt};
                }

                path = paths[current_index];
                ++current_index;
                file_stat = getFileStat(path, false, -1, "File");
            } while (getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files] && file_stat.st_size == 0);

            /// For union mode, check cached columns only for current path, because schema can be different for different files.
            if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::UNION)
            {
                if (auto cached_columns = tryGetColumnsFromCache({path}))
                    return {nullptr, cached_columns, format};
            }

            /// Note: `engine_file_skip_failed_data_files` only protects data reading (`StorageFileSource::generate`),
            /// not schema or format inference: a corrupted file read here still fails the query.
            return {createReadBuffer(path, file_stat, false, -1, compression_method, getContext()), std::nullopt, format};
        }

        void setNumRowsToLastFile(size_t num_rows) override
        {
            if (!getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files])
                return;

            auto key = getKeyForSchemaCache(paths[current_index - 1], *format, format_settings, getContext());
            StorageFile::getSchemaCache(getContext()).addNumRows(key, num_rows);
        }

        void setSchemaToLastFile(const ColumnsDescription & columns) override
        {
            if (!getContext()->getSettingsRef()[Setting::schema_inference_use_cache_for_file])
                return;

            /// For union mode, schema can be different for different files, so we need to
            /// cache last inferred schema only for last processed file.
            auto cache_key = getKeyForSchemaCache(paths[current_index - 1], *format, format_settings, getContext());
            StorageFile::getSchemaCache(getContext()).addColumns(cache_key, columns);
        }

        [[nodiscard]] String getLastFilePath() const override
        {
            if (current_index != 0)
                return paths[current_index - 1];
            return "";
        }

        void setFormatName(const String & format_name) override
        {
            format = format_name;
        }

        [[nodiscard]] bool supportsLastReadBufferRecreation() const override { return true; }

        std::unique_ptr<ReadBuffer> recreateLastReadBuffer() override
        {
            chassert(current_index > 0 && current_index <= paths.size());
            auto path = paths[current_index - 1];
            auto file_stat = getFileStat(path, false, -1, "File");
            return createReadBuffer(path, file_stat, false, -1, compression_method, getContext());
        }

    private:
        std::optional<ColumnsDescription> tryGetColumnsFromCache(const Strings & paths_)
        {
            auto context = getContext();
            if (!context->getSettingsRef()[Setting::schema_inference_use_cache_for_file])
                return std::nullopt;

            /// Check if the cache contains one of the paths.
            auto & schema_cache = StorageFile::getSchemaCache(context);
            struct stat file_stat{};
            for (const auto & path : paths_)
            {
                auto get_last_mod_time = [&]() -> std::optional<time_t>
                {
                    if (0 != platformStat(path, file_stat))
                        return std::nullopt;

                    return file_stat.st_mtime;
                };

                if (format)
                {
                    auto cache_key = getKeyForSchemaCache(path, *format, format_settings, context);
                    if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                        return columns;
                }
                else
                {
                    /// If format is unknown, we can iterate through all possible input formats
                    /// and check if we have an entry with this format and this file in schema cache.
                    /// If we have such entry for some format, we can use this format to read the file.
                    for (const auto & format_name : FormatFactory::instance().getAllInputFormats())
                    {
                        auto cache_key = getKeyForSchemaCache(path, format_name, format_settings, context);
                        if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                        {
                            /// Now format is known. It should be the same for all files.
                            format = format_name;
                            return columns;
                        }
                    }
                }
            }

            return std::nullopt;
        }

        const std::vector<String> & paths;

        size_t current_index = 0;
        std::optional<String> format;
        String compression_method;
        const std::optional<FormatSettings> & format_settings;
    };

    struct ReadBufferFromArchiveIterator : public IReadBufferIterator, WithContext
    {
    public:
        ReadBufferFromArchiveIterator(
            const StorageFile::ArchiveInfo & archive_info_,
            std::optional<String> format_,
            const String & compression_method_,
            const std::optional<FormatSettings> & format_settings_,
            const ContextPtr & context_)
            : WithContext(context_)
            , archive_info(archive_info_)
            , format(std::move(format_))
            , compression_method(compression_method_)
            , format_settings(format_settings_)
        {
        }

        Data next() override
        {
            /// For default mode check cached columns for all initial archive paths (maybe with globs) on first iteration.
            /// If we have cached columns, next() won't be called again.
            if (is_first && getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::DEFAULT)
            {
                for (const auto & archive : archive_info.paths_to_archives)
                {
                    auto cache_key = getArchiveEntryCacheKey(
                        fmt::format("{}::{}", archive, archive_info.path_in_archive),
                        std::nullopt,
                        chooseCompressionMethod(archive_info.path_in_archive, compression_method));
                    if (auto cached_schema = tryGetSchemaFromCache(archive, cache_key))
                        return {nullptr, cached_schema, format};
                }
            }

            std::unique_ptr<ReadBuffer> read_buf;
            while (true)
            {
                if (current_archive_index == archive_info.paths_to_archives.size())
                {
                    if (is_first)
                    {
                        if (format)
                            throw Exception(
                                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                                "The table structure cannot be extracted from a {} format file, because all files are empty. You can specify table structure manually",
                                *format);

                        throw Exception(
                            ErrorCodes::CANNOT_DETECT_FORMAT,
                            "The data format cannot be detected by the contents of the files, because all files are empty. You can specify the format manually");
                    }

                    return {nullptr, std::nullopt, format};
                }

                const auto & archive = archive_info.paths_to_archives[current_archive_index];
                struct stat file_stat{};
                file_stat = getFileStat(archive, false, -1, "File");
                if (file_stat.st_size == 0)
                {
                    if (getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files])
                    {
                        ++current_archive_index;
                        continue;
                    }

                    if (format)
                        throw Exception(
                            ErrorCodes::CANNOT_DETECT_FORMAT,
                            "The table structure cannot be extracted from a {} format file, because the archive {} is empty. "
                            "You can specify table structure manually",
                            *format,
                            archive);

                    throw Exception(
                        ErrorCodes::CANNOT_DETECT_FORMAT,
                        "The data format cannot be detected by the contents of the files, because the archive {} is empty. "
                        "You can specify the format manually",
                        archive);
                }

                auto archive_reader = createArchiveReader(archive);

                if (archive_info.isSingleFileRead())
                {
                    read_buf = archive_reader->readFile(archive_info.path_in_archive, false);
                    ++current_archive_index;
                    if (!read_buf)
                        continue;

                    last_read_file_path = paths_for_schema_cache.emplace_back(fmt::format("{}::{}", archive_reader->getPath(), archive_info.path_in_archive));
                    auto method = chooseCompressionMethod(archive_info.path_in_archive, compression_method);
                    last_read_file_cache_key = getArchiveEntryCacheKey(last_read_file_path, std::nullopt, method);
                    is_first = false;

                    if (auto cached_schema = tryGetSchemaFromCache(archive, last_read_file_cache_key))
                        return {nullptr, cached_schema, format};

                    decompressArchiveEntryReadBuffer(read_buf, archive_entry_read_buffer, method, getContext());
                }
                else
                {
                    if (last_read_buffer)
                    {
                        file_enumerator = archive_reader->nextFile(std::move(last_read_buffer));
                        ++current_entry_index;
                    }
                    else
                    {
                        file_enumerator = archive_reader->firstFile();
                        entry_positions.reset();
                        current_entry_index = 0;
                    }

                    if (!file_enumerator)
                    {
                        ++current_archive_index;
                        continue;
                    }

                    const auto * filename = &file_enumerator->getFileName();
                    auto entry_position = entry_positions.onEntry(*filename);
                    while (!archive_info.filter(*filename))
                    {
                        if (!file_enumerator->nextFile())
                        {
                            archive_reader = nullptr;
                            break;
                        }

                        ++current_entry_index;
                        filename = &file_enumerator->getFileName();
                        entry_position = entry_positions.onEntry(*filename);
                    }

                    if (!archive_reader)
                    {
                        ++current_archive_index;
                        continue;
                    }

                    last_read_file_path = paths_for_schema_cache.emplace_back(fmt::format("{}::{}", archive_reader->getPath(), *filename));
                    auto method = chooseCompressionMethod(*filename, compression_method);
                    last_read_file_cache_key = getArchiveEntryCacheKey(last_read_file_path, entry_position, method);
                    is_first = false;

                    /// If format is unknown we can try to determine it by the file name.
                    if (!format)
                    {
                        auto format_from_file = FormatFactory::instance().tryGetFormatFromFileName(*filename);
                        /// Use this format only if we have a schema reader for it.
                        if (format_from_file && FormatFactory::instance().checkIfFormatHasAnySchemaReader(*format_from_file))
                            format = format_from_file;
                    }

                    if (auto cached_schema = tryGetSchemaFromCache(archive, last_read_file_cache_key))
                    {
                        /// For union mode next() will be called again even if we found cached columns,
                        /// so we need to remember last_read_buffer to continue iterating through files in archive.
                        if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::UNION)
                            last_read_buffer = archive_reader->readFile(std::move(file_enumerator));
                        return {nullptr, cached_schema, format};
                    }

                    read_buf = archive_reader->readFile(std::move(file_enumerator));
                    decompressArchiveEntryReadBuffer(read_buf, archive_entry_read_buffer, method, getContext());
                }

                break;
            }

            return {std::move(read_buf), std::nullopt, format};
        }

        void setPreviousReadBuffer(std::unique_ptr<ReadBuffer> buffer) override
        {
            if (buffer)
                last_read_buffer = takeArchiveEntryReadBuffer(std::move(buffer), archive_entry_read_buffer);
        }

        void setNumRowsToLastFile(size_t num_rows) override
        {
            if (!getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files])
                return;

            auto key = getKeyForSchemaCache(last_read_file_cache_key, *format, format_settings, getContext());
            StorageFile::getSchemaCache(getContext()).addNumRows(key, num_rows);
        }

        void setSchemaToLastFile(const ColumnsDescription & columns) override
        {
            if (!getContext()->getSettingsRef()[Setting::schema_inference_use_cache_for_file])
                return;

            /// For union mode, schema can be different for different files in archive, so we need to
            /// cache last inferred schema only for last processed file.
            auto & schema_cache = StorageFile::getSchemaCache(getContext());
            auto cache_key = getKeyForSchemaCache(last_read_file_cache_key, *format, format_settings, getContext());
            schema_cache.addColumns(cache_key, columns);
        }

        void setFormatName(const String & format_name) override
        {
            format = format_name;
        }

        [[nodiscard]] String getLastFilePath() const override
        {
            return last_read_file_path;
        }

        [[nodiscard]] bool supportsLastReadBufferRecreation() const override { return true; }

        std::unique_ptr<ReadBuffer> recreateLastReadBuffer() override
        {
            if (archive_info.isSingleFileRead())
            {
                chassert(current_archive_index > 0 && current_archive_index <= archive_info.paths_to_archives.size());
                const auto & archive = archive_info.paths_to_archives[current_archive_index - 1];
                auto archive_reader = createArchiveReader(archive);
                std::unique_ptr<ReadBuffer> read_buf = archive_reader->readFile(archive_info.path_in_archive, false);
                decompressArchiveEntryReadBuffer(
                    read_buf, archive_entry_read_buffer, chooseCompressionMethod(archive_info.path_in_archive, compression_method), getContext());
                return read_buf;
            }

            chassert(current_archive_index >= 0 && current_archive_index < archive_info.paths_to_archives.size());
            const auto & archive = archive_info.paths_to_archives[current_archive_index];
            auto archive_reader = createArchiveReader(archive);
            /// The previous buffer has already consumed some data of the entry, and not every archive reader can rewind it
            /// (`LibArchiveReader::currentFile` for tar continues where the previous buffer stopped), so the entry is opened
            /// again from its beginning by enumerating the archive up to it.
            last_read_buffer.reset();
            file_enumerator = archive_reader->firstFile();
            for (size_t i = 0; file_enumerator && i < current_entry_index; ++i)
            {
                if (!file_enumerator->nextFile())
                    file_enumerator.reset();
            }
            if (!file_enumerator)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Cannot find entry {} in archive {} to read it again", current_entry_index, archive);
            auto method = chooseCompressionMethod(file_enumerator->getFileName(), compression_method);
            std::unique_ptr<ReadBuffer> read_buf = archive_reader->readFile(std::move(file_enumerator));
            decompressArchiveEntryReadBuffer(read_buf, archive_entry_read_buffer, method, getContext());
            return read_buf;
        }

    private:
        std::optional<ColumnsDescription> tryGetSchemaFromCache(const std::string & archive_path, const std::string & full_path)
        {
            auto context = getContext();
            if (!context->getSettingsRef()[Setting::schema_inference_use_cache_for_file])
                return std::nullopt;

            struct stat file_stat{};
            auto & schema_cache = StorageFile::getSchemaCache(context);
            auto get_last_mod_time = [&]() -> std::optional<time_t>
            {
                if (0 != platformStat(archive_path, file_stat))
                    return std::nullopt;

                return file_stat.st_mtime;
            };

            if (format)
            {
                auto cache_key = getKeyForSchemaCache(full_path, *format, format_settings, context);
                if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                    return columns;
            }
            else
            {
                /// If format is unknown, we can iterate through all possible input formats
                /// and check if we have an entry with this format and this file in schema cache.
                /// If we have such entry for some format, we can use this format to read the file.
                for (const auto & format_name : FormatFactory::instance().getAllInputFormats())
                {
                    auto cache_key = getKeyForSchemaCache(full_path, format_name, format_settings, context);
                    if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                    {
                        /// Now format is known. It should be the same for all files.
                        format = format_name;
                        return columns;
                    }
                }
            }

            return std::nullopt;
        }

        const StorageFile::ArchiveInfo & archive_info;

        size_t current_archive_index = 0;

        bool is_first = true;

        std::string last_read_file_path;
        std::string last_read_file_cache_key;

        std::unique_ptr<IArchiveReader::FileEnumerator> file_enumerator;
        ArchiveEntryPositions entry_positions;
        /// The 0-based position of the last read entry in enumeration order of the current archive.
        size_t current_entry_index = 0;
        std::unique_ptr<ReadBuffer> last_read_buffer;
        /// See `decompressArchiveEntryReadBuffer`.
        std::unique_ptr<ReadBuffer> archive_entry_read_buffer;

        std::optional<String> format;
        String compression_method;
        const std::optional<FormatSettings> & format_settings;
        std::vector<std::string> paths_for_schema_cache;
    };
}

StorageFile::FileSource StorageFile::FileSource::parse(const String & source, const ContextPtr & context, std::optional<bool> allow_archive_path_syntax)
{
    String filename;
    String path_to_archive;

    if (!allow_archive_path_syntax)
        allow_archive_path_syntax = context->getSettingsRef()[Setting::allow_archive_path_syntax];

    if (*allow_archive_path_syntax)
        std::tie(path_to_archive, filename) = splitToArchivePathAndPathInArchive(source);
    else
        filename = source;

    FileSource res;
    String user_files_path = context->getUserFilesPath();

    /// Set when deduplication collapsed two matching paths into one, see below.
    bool collapsed_a_match = false;

    if (!path_to_archive.empty())
        res.archive_info = getArchiveInfo(path_to_archive, filename, user_files_path, context, res.total_bytes_to_read);
    else
        res.paths = getPathsList(filename, user_files_path, context, res.total_bytes_to_read, collapsed_a_match);

    /// A single returned path usually does mean the source named a single file, which is why a
    /// finite glob matching exactly one file stays writable. The exception is deduplication by
    /// canonical path: it can collapse several matching paths into one, and the read-only guard on
    /// writes must not be unlocked by that, because the source still selected files by pattern.
    /// So ask whether a collapse actually happened rather than whether the source looks globbed.
    res.with_globs = res.paths.size() > 1 || collapsed_a_match;

    if (res.archive_info)
    {
        res.format_from_filenames = FormatFactory::instance().tryGetFormatFromFileName(res.archive_info->path_in_archive);
    }
    else
    {
        for (const String & path : res.paths)
        {
            auto single_file_format = FormatFactory::instance().tryGetFormatFromFileName(path);
            if (!res.format_from_filenames)
            {
                res.format_from_filenames = single_file_format;
            }
            else if (res.format_from_filenames != single_file_format)
            {
                res.format_from_filenames = {};
                break;
            }
        }
    }

    if (!res.paths.empty())
        res.path_for_partitioned_write = res.paths.front();
    else
        res.path_for_partitioned_write = filename;

    return res;
}

std::pair<ColumnsDescription, String> StorageFile::getTableStructureAndFormatFromFileDescriptor(std::optional<String> format, const ContextPtr & context)
{
    /// If we want to read schema from file descriptor we should create
    /// a read buffer from fd, create a checkpoint, read some data required
    /// for schema inference, rollback to checkpoint and then use the created
    /// peekable read buffer on the first read from storage. It's needed because
    /// in case of file descriptor we have a stream of data and we cannot
    /// start reading data from the beginning after reading some data for
    /// schema inference.
    auto file_stat = getFileStat("", true, table_fd, getName());
    /// We will use PeekableReadBuffer to create a checkpoint, so we need a place
    /// where we can store the original read buffer.
    read_buffer_from_fd = createReadBuffer("", file_stat, true, table_fd, compression_method, context);
    auto read_buf = std::make_unique<PeekableReadBuffer>(*read_buffer_from_fd);
    read_buf->setCheckpoint();
    auto read_buffer_iterator = SingleReadBufferIterator(std::move(read_buf));

    ColumnsDescription columns;
    if (format)
        columns = readSchemaFromFormat(*format, format_settings, read_buffer_iterator, context);
    else
        std::tie(columns, format) = detectFormatAndReadSchema(format_settings, read_buffer_iterator, context);

    peekable_read_buffer_from_fd = read_buffer_iterator.releaseBuffer();
    if (peekable_read_buffer_from_fd)
    {
        /// If we have created read buffer in readSchemaFromFormat we should rollback to checkpoint.
        assert_cast<PeekableReadBuffer *>(peekable_read_buffer_from_fd.get())->rollbackToCheckpoint();
        has_peekable_read_buffer_from_fd = true;
    }

    return {columns, *format};
}

std::pair<ColumnsDescription, String> StorageFile::getTableStructureAndFormatFromFileImpl(
    std::optional<String> format,
    const std::vector<String> & paths,
    const String & compression_method,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const std::optional<ArchiveInfo> & archive_info,
    bool structure_is_required)
{
    if (format == "Distributed")
    {
        if (paths.empty())
            throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Cannot get table structure from file, because no files match specified name");

        return {ColumnsDescription(DistributedAsyncInsertSource(paths[0]).getOutputs().front().getHeader().getNamesAndTypesList()), *format};
    }

    if (((archive_info && archive_info->paths_to_archives.empty()) || (!archive_info && paths.empty()))
        && (!format || !FormatFactory::instance().checkIfFormatHasExternalSchemaReader(*format)))
    {
        if (format)
            throw Exception(
                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                "The table structure cannot be extracted from a {} format file, because there are no files with provided path. "
                "You can specify table structure manually", *format);

        throw Exception(
            ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
            "The data format cannot be detected by the contents of the files, because there are no files with provided path. "
            "You can specify the format manually");

    }

    if (archive_info)
    {
        ReadBufferFromArchiveIterator read_buffer_iterator(*archive_info, format, compression_method, format_settings, context);
        if (format)
            return {readSchemaFromFormat(*format, format_settings, read_buffer_iterator, context), *format};

        return detectFormatAndReadSchema(format_settings, read_buffer_iterator, context, structure_is_required);
    }

    ReadBufferFromFileIterator read_buffer_iterator(paths, format, compression_method, format_settings, context);
    if (format)
        return {readSchemaFromFormat(*format, format_settings, read_buffer_iterator, context), *format};

    return detectFormatAndReadSchema(format_settings, read_buffer_iterator, context, structure_is_required);
}

ColumnsDescription StorageFile::getTableStructureFromFile(
    const DB::String & format,
    const std::vector<String> & paths,
    const DB::String & compression_method,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const std::optional<ArchiveInfo> & archive_info)
{
    return getTableStructureAndFormatFromFileImpl(format, paths, compression_method, format_settings, context, archive_info).first;
}

std::pair<ColumnsDescription, String> StorageFile::getTableStructureAndFormatFromFile(
    const std::vector<String> & paths,
    const DB::String & compression_method,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context,
    const std::optional<ArchiveInfo> & archive_info,
    bool structure_is_required)
{
    return getTableStructureAndFormatFromFileImpl(
        std::nullopt, paths, compression_method, format_settings, context, archive_info, structure_is_required);
}

bool StorageFile::supportsSubsetOfColumns(const ContextPtr & context) const
{
    return format_name != "Distributed" && FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(format_name, context, format_settings);
}

namespace
{
/// With `engine_file_skip_failed_data_files`, the input format must only parse the file: an error of
/// a condition evaluated by the reader (`PREWHERE`, a row policy pushed down with it) could not be told
/// apart from an error of a broken file, and the file would be skipped instead of the query failing.
/// So `PREWHERE` is not supported then, and these conditions are evaluated after the read.
/// `supportsPrewhere` has no context of its own, so the settings of the query are used.
bool skipsBrokenDataFilesInCurrentQuery()
{
    auto query_context = CurrentThread::tryGetQueryContext();
    return query_context && query_context->getSettingsRef()[Setting::engine_file_skip_failed_data_files];
}
}

bool StorageFile::supportsPrewhere() const
{
    return supports_prewhere && !skipsBrokenDataFilesInCurrentQuery();
}
bool StorageFile::canMoveConditionsToPrewhere() const
{
    return supports_prewhere && !skipsBrokenDataFilesInCurrentQuery();
}

std::optional<NameSet> StorageFile::supportedPrewhereColumns() const
{
    /// Currently don't support prewhere for virtual columns, columns with default expressions,
    /// and columns taken from file path (hive partitioning).
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getColumnsWithoutDefaultExpressions(/*exclude=*/ hive_partition_columns_to_read_from_file_path);
}

IStorage::ColumnSizeByName StorageFile::getColumnSizes() const
{
    /// Reporting some fake sizes to enable prewhere optimization.
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return metadata_snapshot->getFakeColumnSizes();
}

bool StorageFile::prefersLargeBlocks() const
{
    return FormatFactory::instance().checkIfOutputFormatPrefersLargeBlocks(format_name);
}

bool StorageFile::parallelizeOutputAfterReading(ContextPtr context) const
{
    return FormatFactory::instance().checkParallelizeOutputAfterReading(format_name, context, format_settings);
}

size_t StorageFile::getMaxReadStreams(size_t num_streams, ContextPtr)
{
    size_t files_to_read = 0;
    if (archive_info)
        files_to_read = archive_info->paths_to_archives.size();
    else
    {
        std::lock_guard lock{paths_mutex};
        files_to_read = paths.size();
    }
    return std::min(num_streams, std::max(1uz, files_to_read));
}

StorageFile::StorageFile(int table_fd_, const CommonArguments & args)
    : StorageFile(args)
{
    /// This check goes before any use of the descriptor: otherwise the error would depend on whether
    /// the descriptor is open, and a query could find out which descriptor numbers the server uses.
    if (args.getContext()->getApplicationType() == Context::ApplicationType::SERVER)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Using file descriptor as source of storage isn't allowed for server daemons");
    if (args.format_name == "Distributed")
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Distributed format is allowed only with explicit file path");

    struct stat buf{};
    int res = fstat(table_fd_, &buf);
    if (-1 == res)
        throw ErrnoException(ErrorCodes::CANNOT_FSTAT, "Cannot execute fstat");
    total_bytes_to_read = buf.st_size;

    is_db_table = false;
    use_table_fd = true;
    table_fd = table_fd_;
    setStorageMetadata(args);
}

StorageFile::StorageFile(FileSource file_source_, const CommonArguments & args)
    : StorageFile(args)
{
    paths = std::move(file_source_.paths);
    is_path_with_globs = file_source_.with_globs;
    path_for_partitioned_write = std::move(file_source_.path_for_partitioned_write);
    archive_info = std::move(file_source_.archive_info);
    total_bytes_to_read = file_source_.total_bytes_to_read;

    is_db_table = false;

    file_renamer = FileRenamer(args.rename_after_processing);

    setStorageMetadata(args);
}

StorageFile::StorageFile(FileSource file_source_, bool distributed_processing_, CommonArguments args)
    : StorageFile(std::move(file_source_), args)
{
    distributed_processing = distributed_processing_;
}

StorageFile::StorageFile(const std::string & relative_table_dir_path, const CommonArguments & args)
    : StorageFile(args)
{
    if (relative_table_dir_path.empty())
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Storage {} requires data path", getName());
    if (args.format_name == "Distributed")
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Distributed format is allowed only with explicit file path");

    String table_dir_path = pathToGenericString(pathFromString(base_path) / relative_table_dir_path / "");
    fs::create_directories(pathFromString(table_dir_path));
    paths = {getTablePath(table_dir_path, format_name)};

    std::error_code error;
    size_t size = fs::file_size(pathFromString(paths[0]), error);
    if (!error)
        total_bytes_to_read = size;

    setStorageMetadata(args);
}

StorageFile::StorageFile(const CommonArguments & args)
    : IStorage(args.table_id)
    , format_name(args.format_name)
    , format_settings(args.format_settings)
    , compression_method(args.compression_method)
    , base_path(args.getContext()->getPath())
{
    if (format_name != "Distributed" && format_name != "auto")
        FormatFactory::instance().checkFormatName(format_name);

    /// What happens if this constructor is called directly, and format_name == "auto"?
    /// Will the "auto" be propagated all the way to FormatFactory::getInput and throw exception?
    /// Is this constructor meant to only be called from the other constructors, which then call
    /// setStorageMetadata, which detects format and assigns format_name?
    /// If you know answers to these questions, consider adding a comment or something.
}

void StorageFile::setStorageMetadata(const CommonArguments & args)
{
    StorageInMemoryMetadata storage_metadata;

    if (args.format_name == "Distributed" || args.columns.empty())
    {
        ColumnsDescription columns;
        if (use_table_fd)
        {
            if (format_name == "auto")
                std::tie(columns, format_name) = getTableStructureAndFormatFromFileDescriptor(std::nullopt, args.getContext());
            else
                columns = getTableStructureAndFormatFromFileDescriptor(format_name, args.getContext()).first;
        }
        else
        {
            if (format_name == "auto")
                std::tie(columns, format_name) = getTableStructureAndFormatFromFile(paths, compression_method, format_settings, args.getContext(), archive_info);
            else
                columns = getTableStructureFromFile(format_name, paths, compression_method, format_settings, args.getContext(), archive_info);

            if (!args.columns.empty() && args.columns != columns)
                throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "Table structure and file structure are different");
        }
        storage_metadata.setColumns(columns);
    }
    else
    {
        if (format_name == "auto")
            format_name = getTableStructureAndFormatFromFile(
                paths, compression_method, format_settings, args.getContext(), archive_info, /*structure_is_required=*/false).second;
        /// We don't allow special columns in File storage.
        if (!args.columns.hasOnlyOrdinary())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table engine File doesn't support special columns like MATERIALIZED, ALIAS or EPHEMERAL");
        storage_metadata.setColumns(args.columns);
    }

    storage_metadata.setConstraints(args.constraints);
    storage_metadata.setComment(args.comment);

    const auto sample_path = paths.empty() ? "" : paths[0];

    auto & storage_columns = storage_metadata.columns;

    std::tie(hive_partition_columns_to_read_from_file_path, std::ignore) = HivePartitioningUtils::setupHivePartitioningForFileURLLikeStorage(
        storage_columns,
        sample_path,
        args.columns.empty(),
        format_settings,
        args.getContext());

    storage_metadata.setVirtuals(VirtualColumnUtils::getVirtualsForFileLikeStorage(storage_metadata.columns, args.getContext(), format_settings, PartitionStrategyFactory::StrategyType::NONE, sample_path));
    setInMemoryMetadata(storage_metadata);

    supports_prewhere = format_name != "Distributed" && FormatFactory::instance().checkIfFormatSupportsPrewhere(format_name, args.getContext(), format_settings);
}

static std::chrono::seconds getLockTimeout(const ContextPtr & context)
{
    const Settings & settings = context->getSettingsRef();
    Int64 lock_timeout = settings[Setting::lock_acquire_timeout].totalSeconds();
    if (settings[Setting::max_execution_time].totalSeconds() != 0 && settings[Setting::max_execution_time].totalSeconds() < lock_timeout)
        lock_timeout = settings[Setting::max_execution_time].totalSeconds();
    return saturatedSeconds(lock_timeout);
}

/// `RWLockImpl::getLock` reads a zero timeout as "wait forever", while a zero `lock_acquire_timeout` has
/// always meant "do not wait at all" here; it turns a negative duration into an already-expired deadline.
static constexpr auto no_wait_timeout = std::chrono::milliseconds(-1);

static std::chrono::milliseconds getLockTimeoutMs(const ContextPtr & context)
{
    auto timeout = std::chrono::duration_cast<std::chrono::milliseconds>(getLockTimeout(context));
    return timeout == std::chrono::milliseconds::zero() ? no_wait_timeout : timeout;
}

RWLockImpl::LockHolder StorageFile::tryLockRwlock(RWLockImpl::Type type, const ContextPtr & context) const
{
    const String query_id = context ? context->getInitialQueryId() : RWLockImpl::NO_QUERY;
    return rwlock->getLock(type, query_id, getLockTimeoutMs(context), /*throw_in_fast_path=*/ false);
}

RWLockImpl::LockHolder StorageFile::lockRwlock(RWLockImpl::Type type, const ContextPtr & context) const
{
    auto holder = tryLockRwlock(type, context);
    if (!holder)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");
    return holder;
}

using StorageFilePtr = std::shared_ptr<StorageFile>;

StorageFileSource::FilesIterator::FilesIterator(
    const Strings & files_,
    std::optional<StorageFile::ArchiveInfo> archive_info_,
    const ActionsDAG::Node * predicate,
    const NamesAndTypesList & virtual_columns_,
    const NamesAndTypesList & hive_columns_,
    const ContextPtr & context_,
    bool distributed_processing_,
    String archive_member_path_,
    std::optional<FormatSettings> format_settings_)
    : WithContext(context_)
    , files(files_)
    , archive_info(std::move(archive_info_))
    , distributed_processing(distributed_processing_)
    , virtual_columns(virtual_columns_)
    , hive_columns(hive_columns_)
    , format_settings(std::move(format_settings_))
    , archive_member_path(std::move(archive_member_path_))
{
    std::optional<ActionsDAG> filter_dag;
    auto & filter_sources = archive_info ? archive_info->paths_to_archives : files;
    if (!distributed_processing && (!archive_info || !archive_member_path.empty()) && !filter_sources.empty())
        filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(predicate, virtual_columns_, context_, hive_columns_);

    if (filter_dag)
    {
        if (VirtualColumnUtils::buildSetsForDAG(*filter_dag, context_))
        {
            auto actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(context_));
            Strings filter_paths = filter_sources;
            if (!archive_member_path.empty())
            {
                for (auto & path : filter_paths)
                    path += fmt::format("::{}", archive_member_path);
            }
            std::vector<String> archive_member_names;
            if (!archive_member_path.empty())
                archive_member_names.assign(filter_sources.size(), archive_member_path);
            VirtualColumnUtils::filterSourcesByIndexes(
                filter_sources,
                VirtualColumnUtils::getFilterByPathAndFileIndexes(
                    filter_paths, actions, virtual_columns_, hive_columns_, context_,
                    format_settings,
                    archive_member_path.empty() ? nullptr : &archive_member_names));
        }
        else
            deferred_filter_actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(context_));
    }
}

String StorageFileSource::FilesIterator::next()
{
    if (distributed_processing)
    {
        auto task = getContext()->getClusterFunctionReadTaskCallback()();
        if (!task || task->isEmpty())
            return {};

        /// The read task may come from a client impersonating an initiator server, so validate the path.
        checkCreationIsAllowedResolvingDotDot(getContext(), getContext()->getUserFilesPath(), task->path, /*can_be_directory=*/ true,
            /*can_be_inaccessible=*/ getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files]);

        return task->path;
    }

    const auto & fs = isReadFromArchive() ? archive_info->paths_to_archives : files;

    while (true)
    {
        auto current_index = index.fetch_add(1, std::memory_order_relaxed);
        if (current_index >= fs.size())
            return {};

        auto path = fs[current_index];
        if (deferred_filter_actions)
        {
            std::vector<String> filtered_files({path});
            std::vector<String> filter_paths({path});
            if (!archive_member_path.empty())
                filter_paths.front() += fmt::format("::{}", archive_member_path);
            std::vector<String> archive_member_names;
            if (!archive_member_path.empty())
                archive_member_names.push_back(archive_member_path);
            VirtualColumnUtils::filterSourcesByIndexes(
                filtered_files,
                VirtualColumnUtils::getFilterByPathAndFileIndexes(
                    filter_paths, deferred_filter_actions, virtual_columns, hive_columns, getContext(),
                    format_settings,
                    archive_member_path.empty() ? nullptr : &archive_member_names));
            if (filtered_files.empty())
                continue;
        }

        return path;
    }
}

std::optional<Strings> StorageFileSource::FilesIterator::tryGetFiles() const
{
    if (distributed_processing || isReadFromArchive() || deferred_filter_actions)
        return {};
    return files;
}

const String & StorageFileSource::FilesIterator::getFileNameInArchive()
{
    if (archive_info->path_in_archive.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected only 1 filename but it's empty");

    return archive_info->path_in_archive;
}

StorageFileSource::StorageFileSource(
    const ReadFromFormatInfo & info,
    std::shared_ptr<StorageFile> storage_,
    const ContextPtr & context_,
    UInt64 max_block_size_,
    FilesIteratorPtr files_iterator_,
    std::unique_ptr<ReadBuffer> read_buf_,
    bool need_only_count_,
    bool count_in_one_chunk_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_,
    LazyFileRegistryPtr lazy_row_index_registry_,
    TopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key_,
    const UUID & query_condition_cache_table_id_,
    SplitFilePtr split_file_,
    RowsToReadTotalPtr rows_to_read_total_)
    : ISource(std::make_shared<const Block>(info.source_header), false)
    , WithContext(context_)
    , storage(std::move(storage_))
    , files_iterator(std::move(files_iterator_))
    , read_buf(std::move(read_buf_))
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
    , query_condition_cache_table_id(query_condition_cache_table_id_)
    , top_k_query_condition_cache_key(std::move(top_k_query_condition_cache_key_))
    , split_file(std::move(split_file_))
    , rows_to_read_counter(*this, std::move(rows_to_read_total_))
    , columns_description(info.columns_description)
    , requested_columns(info.requested_columns)
    , requested_virtual_columns(info.requested_virtual_columns)
    , block_for_format(info.format_header)
    , serialization_hints(info.serialization_hints)
    , map_columns_read_by_keys(info.map_columns_read_by_keys)
    , map_columns_read_by_values(info.map_columns_read_by_values)
    , hive_partition_columns_to_read_from_file_path(info.hive_partition_columns_to_read_from_file_path)
    , hive_partition_columns_read_by_defaults(info.hive_partition_columns_read_by_defaults)
    , max_block_size(max_block_size_)
    , need_only_count(need_only_count_)
    , count_in_one_chunk(count_in_one_chunk_)
    , lazy_row_index_registry(std::move(lazy_row_index_registry_))
{
    /// Before `readers_counter` is incremented: if the constructor throws, `beforeDestroy` does not run.
    if (storage->format_name != "Distributed" && getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files]
        && canUseNumRowsFromSchemaCache(storage->format_settings, getContext()))
        num_rows_cache_header_hash = getColumnNamesHashForNumRowsCache(storage->format_name, storage->format_settings, block_for_format, getContext());

    if (!storage->use_table_fd)
    {
        read_lock = storage->lockRwlock(RWLockImpl::Read, getContext());
        storage->readers_counter.fetch_add(1, std::memory_order_release);
    }
}

void StorageFileSource::beforeDestroy()
{
    if (storage->file_renamer.isEmpty())
        return;

    /// A Write acquisition takes the lock's fast path, which refuses outright while the same query holds a Read lock.
    read_lock.reset();
    int32_t cnt = storage->readers_counter.fetch_sub(1, std::memory_order_acq_rel);

    if (std::uncaught_exceptions() == 0 && cnt == 1 && !storage->was_renamed)
    {
        auto exclusive_lock = storage->tryLockRwlock(RWLockImpl::Write, getContext());

        if (!exclusive_lock)
            return;
        if (storage->readers_counter.load(std::memory_order_acquire) != 0 || storage->was_renamed)
            return;

        for (auto & file_path_ref : storage->paths)
        {
            try
            {
                auto file_path = pathFromString(file_path_ref);
                String new_filename = storage->file_renamer.generateNewFilename(pathToGenericString(file_path.filename()));
                file_path.replace_filename(pathFromString(new_filename));

                // Checking access rights. The path is the one the rename will operate on, so a `..` in
                // it must be resolved and not folded lexically.
                checkCreationIsAllowedResolvingDotDot(getContext(), getContext()->getUserFilesPath(), pathToGenericString(file_path), true);

                // Checking an existing of new file
                if (fs::exists(file_path))
                    throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "File {} already exists", pathToGenericString(file_path));

                fs::rename(pathFromString(file_path_ref), file_path);
                {
                    std::lock_guard paths_lock{storage->paths_mutex};
                    file_path_ref = pathToGenericString(file_path);
                }
                storage->was_renamed = true;
            }
            catch (const std::exception & e)
            {
                // Cannot throw exception from destructor, will write only error
                LOG_ERROR(getLogger("~StorageFileSource"), "Failed to rename file {}: {}", file_path_ref, e.what());
                continue;
            }
        }
    }
}

StorageFileSource::~StorageFileSource()
{
    try
    {
        beforeDestroy();
        writePendingTopKQueryConditionCacheEntries();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

bool StorageFileSource::canSkipFileByCachedStatistics()
{
#if USE_PARQUET
    /// Only a settled version token proves that the file was not rewritten since its statistics were kept.
    if (storage->use_table_fd || storage->archive_info || !current_file_version_settled || !current_file_cache_version
        || !format_filter_info || !format_filter_info->filter_actions_dag || format_filter_info->column_mapper
        || !boost::iequals(storage->format_name, "Parquet") || !getContext()->getSettingsRef()[Setting::use_parquet_metadata_cache])
        return false;

    if (!cached_statistics_filter_prepared)
    {
        cached_statistics_filter_prepared = true;
        cached_statistics_filter = ParquetCachedStatisticsFilter::create(
            format_filter_info, block_for_format, storage->format_settings ? *storage->format_settings : getFormatSettings(getContext()));
    }
    if (!cached_statistics_filter)
        return false;

    auto metadata_cache = getContext()->tryGetParquetMetadataCache();
    if (!metadata_cache)
        return false;
    auto num_row_groups = cached_statistics_filter->canSkipFile(*metadata_cache, current_path, *current_file_cache_version);
    /// The file may have been rewritten since it was stat-ed; then it is opened, and the read fails close.
    if (!num_row_groups || !fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version))
        return false;

    if (split_file)
    {
        /// The source of each bucket counts the row groups of its bucket as pruned, so that the total does not depend
        /// on which sources read their buckets and which skip them: the statistics kept by the reader of one bucket
        /// may let the sources of the other buckets, that start later in the same query, skip the file.
        /// The file is counted as skipped once.
        const auto * bucket = typeid_cast<const ParquetFileBucketInfo *>(split_file->buckets.at(split_file_bucket).get());
        if (!bucket)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A bucket of the split Parquet file {} is not a Parquet bucket", current_path);
        ParquetCachedStatisticsFilter::countSkippedFile(bucket->row_group_ids.size(), /*count_file=*/ split_file_bucket == 0);
    }
    else
    {
        ParquetCachedStatisticsFilter::countSkippedFile(*num_row_groups);
    }
    return true;
#else
    return false;
#endif
}

void StorageFileSource::writePendingTopKQueryConditionCacheEntries()
{
    /// A file changed during the query: the files read are not the ones the key describes.
    if (pending_top_k_query_condition_cache_entries.empty() || top_k_query_condition_cache_key->isInvalidated())
        return;

    /// The threshold only ever tightens towards the final one, whatever state the query is in:
    /// a row group whose rows all sort strictly beyond it holds no row of the result - `__topKFilter`
    /// keeps rows equal to the threshold, as they may still tie-break into the result.
    const auto & tracker = *format_filter_info->top_k_filter->threshold_tracker;
    for (const auto & entry : pending_top_k_query_condition_cache_entries)
    {
        std::unordered_set<size_t> matched_row_groups(entry.matched_row_groups.begin(), entry.matched_row_groups.end());
        if (tracker.isSet())
            for (const auto & [row_group, best_value] : entry.best_values)
                if (!tracker.isValueInsideThreshold(best_value))
                    matched_row_groups.erase(row_group);

        writeQueryConditionCacheEntry(
            query_condition_cache_table_id,
            entry.cache_file_key,
            top_k_query_condition_cache_key->condition_hash,
            top_k_query_condition_cache_key->condition,
            entry.total_row_groups,
            matched_row_groups,
            getContext());
    }
}


bool StorageFileSource::tryGetCountFromCache(const struct stat & file_stat)
{
    if (!getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files])
        return false;

    auto num_rows_from_cache = tryGetNumRowsFromCache(current_archive_entry_cache_key.value_or(current_path), file_stat.st_mtime);
    if (!num_rows_from_cache)
        return false;

    rows_to_read_counter.countFile(*num_rows_from_cache);

    /// We should not return single chunk with all number of rows,
    /// because there is a chance that this chunk will be materialized later
    /// (it can cause memory problems even with default values in columns or when virtual columns are requested).
    /// Instead, we use special ConstChunkGenerator that will generate chunks
    /// with max_block_size rows until total number of rows is reached.
    /// One chunk is fine when nothing reads the columns, see `readsOnlyRowCount`.
    auto const_chunk_generator = std::make_shared<ConstChunkGenerator>(
        std::make_shared<const Block>(block_for_format), *num_rows_from_cache, count_in_one_chunk ? *num_rows_from_cache : max_block_size);
    QueryPipelineBuilder builder;
    builder.init(Pipe(const_chunk_generator));
    builder.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<RowTransformTrackingErrors<ExtractColumnsTransform>>(row_transform_failed, header, requested_columns);
    });
    pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
    pipeline->disableProfileEventUpdate();
    reader = std::make_unique<PullingPipelineExecutor>(*pipeline);
    return true;
}

namespace
{
    /// Creating the input format may also open and read files other than the input file, and run
    /// queries: the file of `input_format_record_errors_file_path`, a template of the `Template` format,
    /// a format schema, which may come from a query (`format_schema_source = 'query'`). Their errors
    /// belong to the configuration of the query, not to the input file, which must not be skipped
    /// because of them. So an error is attributed to the input file only if:
    /// - it was thrown by a read of the input buffer, which `ReadBuffer::next` cancels then, whatever
    ///   the format, e.g. a decompression error while the format peeks at the start of the input. The
    ///   buffer is also canceled by `FormatFactory::getInput` if a read of its wrapper over the buffer
    ///   failed, e.g. of the one that decodes UTF-16;
    /// - or it is a read or seek error that names the input file, e.g. from a read at a position, which
    ///   does not use `ReadBuffer::next`. A failure to open or to stat a file never is: the input file
    ///   is already open at this point;
    /// - or the format reads the input while it is created (`reads_input`), e.g. the footer of a `Parquet`
    ///   file, and fails on its contents. Such formats have no external configuration of this kind, and
    ///   their logger of errors is created separately, outside of the skip handling.
    /// Errors attributed to the input file are then classified by `isBrokenFileError`.
    /// Only for the errors thrown while the format is created: the errors thrown while the pipeline is
    /// executed are copied to `Exception` by the executor, which loses the path of an `ErrnoException`.
    bool isErrorOfInputFileWhileCreatingFormat(const Exception & e, const ReadBuffer & input, bool reads_input)
    {
        if (input.isCanceled())
            return true;

        const int code = e.code();
        if (code == ErrorCodes::FILE_DOESNT_EXIST
            || code == ErrorCodes::CANNOT_OPEN_FILE
            || code == ErrorCodes::CANNOT_STAT
            || code == ErrorCodes::CANNOT_FSTAT)
            return false;

        if (code == ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR || code == ErrorCodes::CANNOT_SEEK_THROUGH_FILE)
        {
            const auto * errno_exception = dynamic_cast<const ErrnoException *>(&e);
            if (!errno_exception)
                return false;
            const auto path = errno_exception->getPath();
            const String input_file_name = getFileNameFromReadBuffer(input);
            return path && !input_file_name.empty() && *path == input_file_name;
        }

        return reads_input;
    }

    /// Errors that input formats raise on broken data while reading it - a malformed type name in a
    /// `Native` file, data that does not match the template of the `Template` format, a column of an
    /// unexpected type, a truncated `Avro` file, a malformed `Protobuf` message, a corrupted name of a column in the header of
    /// a `RowBinaryWithNames` file. While the format is created, the same codes come from its configuration (a
    /// template, a schema), so they are skippable only while the data is read, when the format only
    /// parses the input: the conditions of the query are not evaluated by it, and the errors of the
    /// transforms after it are tracked by `RowTransformTrackingErrors`, and the errors of the schema
    /// registry of `AvroConfluent`, by `IInputFormat::isErrorOfExternalSchema`.
    bool isBrokenDataErrorWhileReading(int code)
    {
        return code == ErrorCodes::SYNTAX_ERROR
            || code == ErrorCodes::INVALID_TEMPLATE_FORMAT
            || code == ErrorCodes::TYPE_MISMATCH
            || code == ErrorCodes::AVRO_EXCEPTION
            || code == ErrorCodes::UNKNOWN_PROTOBUF_FORMAT
            || code == ErrorCodes::CANNOT_SKIP_UNKNOWN_FIELD;
    }

    /// Errors that `engine_file_skip_failed_data_files` may skip: those caused by a file that
    /// cannot be opened or whose contents are broken - open and stat failures, truncated input,
    /// decompression failures, unreadable archives, and format parse errors. Every other error
    /// (a query-level limit, cancellation, a bad setting, an exception in a default expression,
    /// a logical error, ...) is not attributable to the file and always propagates.
    bool isBrokenFileError(int code)
    {
        return isParseError(code)
            || code == ErrorCodes::CANNOT_PARSE_TEXT
            /// Raised by input formats on structurally invalid content, e.g. a corrupted type name or
            /// size in a `Native` file, or a `NULL` for a non-`Nullable` column.
            || code == ErrorCodes::UNKNOWN_TYPE
            || code == ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
            || code == ErrorCodes::TOO_LARGE_ARRAY_SIZE
            || code == ErrorCodes::INCORRECT_INDEX
            || code == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF
            || code == ErrorCodes::UNEXPECTED_END_OF_FILE
            || code == ErrorCodes::FILE_DOESNT_EXIST
            || code == ErrorCodes::CANNOT_OPEN_FILE
            || code == ErrorCodes::CANNOT_STAT
            || code == ErrorCodes::CANNOT_FSTAT
            || code == ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR
            || code == ErrorCodes::CANNOT_SEEK_THROUGH_FILE
            || code == ErrorCodes::CANNOT_DECOMPRESS
            || code == ErrorCodes::CORRUPTED_DATA
            || code == ErrorCodes::CHECKSUM_DOESNT_MATCH
            || code == ErrorCodes::ZLIB_INFLATE_FAILED
            || code == ErrorCodes::LZMA_STREAM_DECODER_FAILED
            || code == ErrorCodes::ZSTD_DECODER_FAILED
            || code == ErrorCodes::BZIP2_STREAM_DECODER_FAILED
            || code == ErrorCodes::LZ4_DECODER_FAILED
            || code == ErrorCodes::SNAPPY_UNCOMPRESS_FAILED
            || code == ErrorCodes::BROTLI_READ_FAILED
            || code == ErrorCodes::CANNOT_UNPACK_ARCHIVE
            /// A file of the `Distributed` format that does not start with the signature of a batch.
            || code == ErrorCodes::UNKNOWN_DISTRIBUTED_ASYNC_INSERT_FORMAT_VERSION;
    }
}

Chunk StorageFileSource::generate()
{
    const bool is_one_format = Poco::toLower(storage->format_name) == "one";

    /// Fills `_size` and `_time` of the current file.
    auto stat_current_file = [&]
    {
        struct stat file_stat = getFileStat(current_path, storage->use_table_fd, storage->table_fd, storage->getName());
        current_file_size = file_stat.st_size;
        current_file_last_modified = Poco::Timestamp::fromEpochTime(file_stat.st_mtime);
        return file_stat;
    };

    /// Throws `CANNOT_STAT`, which is an error of the file, if it is impossible to tell whether the file exists.
    auto file_exists = [](const String & path)
    {
        std::error_code ec;
        bool exists = false;
        if (isInaccessible(pathFromString(path), ec, &exists))
            throw Exception(ErrorCodes::CANNOT_STAT, "Cannot stat file {}: {}", path, ec.message());
        return exists;
    };

    /// Rethrows the in-flight exception unless `engine_file_skip_failed_data_files` is enabled
    /// and the error can be attributed to a broken file. `while_reading_data` - the error was thrown
    /// while the data was read by the pipeline. Must be invoked from within a `catch` block.
    auto rethrow_unless_skippable = [&](int error_code, bool while_reading_data)
    {
        const bool broken_file = isBrokenFileError(error_code) || (while_reading_data && isBrokenDataErrorWhileReading(error_code));
        if (!broken_file || !getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files])
            throw;
    };

    /// Common handler for `engine_file_skip_failed_data_files`: rethrows the in-flight exception
    /// unless it can be skipped, otherwise logs a warning and resets reader state so the outer
    /// loop can advance to the next file. Must be invoked from within a `catch` block.
    auto skip_or_rethrow = [&](int error_code, bool while_reading_data)
    {
        rethrow_unless_skippable(error_code, while_reading_data);
        LOG_WARNING(storage->log, "Skipping file {} due to an error: {}", current_path, getCurrentExceptionMessage(false));
        /// The rows of a skipped file do not contribute to the `ORDER BY ... LIMIT` threshold.
        checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ false);
        total_rows_in_file = 0;
        current_file_index.reset();
        reader.reset();
        pipeline = nullptr;
        input_format.reset();
        if (files_iterator->isReadFromArchive())
        {
            /// Advance within the current archive so subsequent good entries are not lost.
            if (files_iterator->isSingleFileReadFromArchive())
            {
                file_enumerator = nullptr;
            }
            else if (file_enumerator)
            {
                /// The enumerator was not consumed into `read_buf` (e.g. `One` format); advance it directly.
                try
                {
                    if (!file_enumerator->nextFile())
                        file_enumerator = nullptr;
                }
                catch (const Exception & e)
                {
                    if (!isBrokenFileError(e.code()))
                        throw;
                    file_enumerator = nullptr;
                    archive_reader.reset();
                }
            }
            else if (archive_reader && read_buf)
            {
                try
                {
                    file_enumerator = archive_reader->nextFile(takeArchiveEntryReadBuffer(std::move(read_buf), archive_entry_read_buf));
                }
                catch (const Exception & e)
                {
                    if (!isBrokenFileError(e.code()))
                        throw;
                    file_enumerator = nullptr;
                    archive_reader.reset();
                }
            }
        }
        read_buf.reset();
        archive_entry_read_buf.reset();
        if (storage->use_table_fd)
            finished_generate = true;
    };

    /// Handler for failures while opening or enumerating an archive: the whole archive is
    /// abandoned (its remaining entries cannot be trusted) and the outer loop advances to the
    /// next archive. Must be invoked from within a `catch` block.
    auto skip_archive_or_rethrow = [&](int error_code)
    {
        rethrow_unless_skippable(error_code, /*while_reading_data=*/ false);
        LOG_WARNING(storage->log, "Skipping archive {} due to an error: {}", current_path, getCurrentExceptionMessage(false));
        file_enumerator = nullptr;
        archive_reader.reset();
        read_buf.reset();
        archive_entry_read_buf.reset();
    };

    while (!finished_generate)
    {
        /// Open file lazily on first read. This is needed to avoid too many open files from different streams.
        if (!reader)
        {
            if (!storage->use_table_fd)
            {
                if (files_iterator->isReadFromArchive())
                {
                    if (files_iterator->isSingleFileReadFromArchive())
                    {
                        auto archive = files_iterator->next();
                        if (archive.empty())
                            return {};

                        current_path = archive;
                        try
                        {
                            if (!file_exists(archive))
                            {
                                if (getContext()->getSettingsRef()[Setting::engine_file_empty_if_not_exists])
                                    continue;

                                throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} doesn't exist", archive);
                            }

                            auto file_stat = getFileStat(archive, storage->use_table_fd, storage->table_fd, storage->getName());
                            if (getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files] && file_stat.st_size == 0)
                                continue;

                            archive_reader = createArchiveReader(archive);
                            filename_override = files_iterator->getFileNameInArchive();

                            current_path = fmt::format("{}::{}", archive_reader->getPath(), *filename_override);
                            current_archive_entry_cache_key = getArchiveEntryCacheKey(
                                current_path, std::nullopt, chooseCompressionMethod(*filename_override, storage->compression_method));
                            if (need_only_count && tryGetCountFromCache(file_stat))
                                continue;

                            if (is_one_format)
                            {
                                if (!archive_reader->fileExists(*filename_override))
                                    continue;

                                /// `One` produces a single row per file without consuming the underlying `ReadBuffer`.
                                read_buf = std::make_unique<EmptyReadBuffer>();
                            }
                            else
                            {
                                read_buf = archive_reader->readFile(*filename_override, /*throw_on_not_found=*/false);
                                if (!read_buf)
                                    continue;

                                if (auto progress_callback = getContext()->getFileProgressCallback())
                                    progress_callback(FileProgress(0, tryGetFileSizeFromReadBuffer(*read_buf).value_or(0)));

                                decompressArchiveEntryReadBuffer(
                                    read_buf, archive_entry_read_buf, chooseCompressionMethod(*filename_override, storage->compression_method), getContext());
                            }
                        }
                        catch (const Exception & e)
                        {
                            skip_archive_or_rethrow(e.code());
                            continue;
                        }
                    }
                    else
                    {
                        std::optional<size_t> entry_position;
                        try
                        {
                            while (true)
                            {
                                if (file_enumerator == nullptr)
                                {
                                    auto archive = files_iterator->next();
                                    if (archive.empty())
                                        return {};

                                    current_path = archive;
                                    if (!file_exists(archive))
                                    {
                                        if (getContext()->getSettingsRef()[Setting::engine_file_empty_if_not_exists])
                                            continue;

                                        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} doesn't exist", archive);
                                    }

                                    current_archive_stat = getFileStat(archive, storage->use_table_fd, storage->table_fd, storage->getName());
                                    if (getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files] && current_archive_stat.st_size == 0)
                                        continue;

                                    archive_reader = createArchiveReader(archive);
                                    file_enumerator = archive_reader->firstFile();
                                    entry_positions.reset();
                                    continue;
                                }

                                bool file_found = true;
                                entry_position = entry_positions.onEntry(file_enumerator->getFileName());
                                while (!files_iterator->validFileInArchive(file_enumerator->getFileName()))
                                {
                                    if (!file_enumerator->nextFile())
                                    {
                                        file_found = false;
                                        break;
                                    }
                                    entry_position = entry_positions.onEntry(file_enumerator->getFileName());
                                }

                                if (file_found)
                                {
                                    filename_override = file_enumerator->getFileName();
                                    break;
                                }

                                file_enumerator = nullptr;
                            }

                            chassert(file_enumerator);
                            current_path = fmt::format("{}::{}", archive_reader->getPath(), *filename_override);
                            current_archive_entry_cache_key = getArchiveEntryCacheKey(
                                current_path, entry_position, chooseCompressionMethod(*filename_override, storage->compression_method));
                            current_file_size = file_enumerator->getFileInfo().uncompressed_size;
                            current_file_last_modified = file_enumerator->getFileInfo().last_modified;
                            if (need_only_count && tryGetCountFromCache(current_archive_stat))
                                continue;

                            if (is_one_format)
                            {
                                /// `One` produces a single row per file without consuming the underlying `ReadBuffer`.
                                read_buf = std::make_unique<EmptyReadBuffer>();
                            }
                            else
                            {
                                read_buf = archive_reader->readFile(std::move(file_enumerator));
                                if (auto progress_callback = getContext()->getFileProgressCallback())
                                    progress_callback(FileProgress(0, tryGetFileSizeFromReadBuffer(*read_buf).value_or(0)));

                                decompressArchiveEntryReadBuffer(
                                    read_buf, archive_entry_read_buf, chooseCompressionMethod(*filename_override, storage->compression_method), getContext());
                            }
                        }
                        catch (const Exception & e)
                        {
                            skip_archive_or_rethrow(e.code());
                            continue;
                        }
                    }
                }
                else
                {
                    if (split_file)
                    {
                        split_file_bucket = split_file->next_bucket.fetch_add(1);
                        current_path = split_file_bucket < split_file->buckets.size() ? split_file->path : String{};
                    }
                    else
                    {
                        current_path = files_iterator->next();
                    }
                    current_archive_entry_cache_key.reset();
                    rows_to_read_counter.nextFile(!current_path.empty());
                    if (current_path.empty())
                    {
                        read_buf.reset();
                        return {};
                    }

                    bool exists = false;
                    try
                    {
                        exists = file_exists(current_path);
                    }
                    catch (const Exception & e)
                    {
                        skip_or_rethrow(e.code(), /*while_reading_data=*/ false);
                        continue;
                    }

                    if (!exists)
                    {
                        /// The file existed when it was split, and the other buckets may be read already:
                        /// skipping only this one would return a part of the file.
                        if (split_file)
                            throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
                                "File {} was removed while being read. Rerun the query", current_path);

                        if (getContext()->getSettingsRef()[Setting::engine_file_empty_if_not_exists])
                        {
                            /// The file existed when the TopK key was made, so it has changed since.
                            checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ false);
                            continue;
                        }

                        /// E.g. the file was removed after the glob was expanded. Nothing is open yet.
                        if (getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files])
                        {
                            LOG_WARNING(storage->log, "Skipping file {} because it doesn't exist", current_path);
                            checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ false);
                            continue;
                        }

                        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} doesn't exist", current_path);
                    }
                }

                /// Special case for distributed format. Defaults are not needed here.
                if (storage->format_name == "Distributed")
                {
                    try
                    {
                        stat_current_file();
                    }
                    catch (const Exception & e)
                    {
                        skip_or_rethrow(e.code(), /*while_reading_data=*/ false);
                        continue;
                    }

                    /// The constructor opens the file and reads its header and its first block, and nothing else,
                    /// so its errors are those of reading the data. The transforms are created outside of the skip
                    /// handling: their errors, e.g. a missing column, belong to the query.
                    std::shared_ptr<DistributedAsyncInsertSource> source;
                    try
                    {
                        source = std::make_shared<DistributedAsyncInsertSource>(current_path);

                        /// E.g. the file is truncated right after its header.
                        if (!requested_columns.empty() && source->getPort().getHeader().empty())
                            throw Exception(ErrorCodes::INCORRECT_DATA, "File {} of the Distributed format has no blocks", current_path);
                    }
                    catch (const Exception & e)
                    {
                        skip_or_rethrow(e.code(), /*while_reading_data=*/ true);
                        continue;
                    }

                    QueryPipelineBuilder builder;
                    builder.init(Pipe(std::move(source)));
                    builder.addSimpleTransform([&](const SharedHeader & header)
                    {
                        return std::make_shared<RowTransformTrackingErrors<ExtractColumnsTransform>>(row_transform_failed, header, requested_columns);
                    });

                    pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
                    pipeline->disableProfileEventUpdate();
                    reader = std::make_unique<PullingPipelineExecutor>(*pipeline);
                    continue;
                }
            }

            /// The source of a split file keeps its buffer between buckets but checks the file version for each.
            if (!read_buf || split_file)
            {
                struct stat file_stat{};
                try
                {
                    file_stat = stat_current_file();
                }
                catch (const Exception & e)
                {
                    skip_or_rethrow(e.code(), /*while_reading_data=*/ false);
                    continue;
                }

                /// Build a sub-second-precision version token for the format metadata cache key.
                /// `st_mtime` alone is second-resolution, so an in-place rewrite within the same
                /// second that keeps the file size unchanged would otherwise reuse a stale entry.
                PlatformFileVersion file_version;
                const bool file_version_known = 0
                    == (storage->use_table_fd ? platformFileVersionOfDescriptor(storage->table_fd, file_version)
                                              : platformFileVersion(current_path, file_version));
                if (file_version_known)
                    current_file_cache_version = computeFileCacheVersionToken(file_version);
                else
                    current_file_cache_version.reset();

                /// The version token above proves a rewrite only after the file has settled.
                /// Filesystem timestamps are coarser than the wall clock (one clock tick of
                /// ~1-10 ms on most Linux filesystems, a full second on ext3, two seconds on
                /// FAT), so a rewrite that keeps the file identity and the byte size and lands
                /// in the same timestamp tick as the previous write produces an identical token.
                /// Once the last modification is comfortably in the past, its tick is over and
                /// any further write is guaranteed to change the token. The query condition
                /// cache skips whole row groups based on this token, so for files modified more
                /// recently - or with an mtime in the future, e.g. due to clock skew on a
                /// network mount - it fails close and stays bypassed (see the gates below)
                /// rather than risking stale results.
                current_file_version_settled = file_version_known && isFileCacheVersionTokenSettled(file_version.mtime_sec);

                /// The buckets of a split file describe the version of the file that was split.
                /// A version that cannot be read (the file was removed after the `stat` above) is a change too.
                if (split_file && (!current_file_cache_version || *current_file_cache_version != split_file->file_cache_version))
                    throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
                        "File {} was modified while being read. Rerun the query", current_path);

                if (getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files] && file_stat.st_size == 0)
                {
                    /// A skipped file still counts: it may have been emptied after the TopK key was made.
                    checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ true);
                    continue;
                }

                if (need_only_count && tryGetCountFromCache(file_stat))
                    continue;

                if (canSkipFileByCachedStatistics())
                {
                    /// As if the reader had skipped every row group of the file by its statistics.
                    checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ true);
                    continue;
                }

                try
                {
                    if (is_one_format)
                    {
                        /// `One` produces a single row per file without consuming the underlying `ReadBuffer`.
                        read_buf = std::make_unique<EmptyReadBuffer>();
                    }
                    else if (!read_buf)
                    {
                        read_buf = createReadBuffer(current_path, file_stat, storage->use_table_fd, storage->table_fd, storage->compression_method, getContext());

                        /// `createReadBuffer` opens the file by path, strictly after the `stat` above computed
                        /// `current_file_cache_version`. Another writer - e.g. a second `File` table pointing at
                        /// the same path, which is guarded by its own independent `rwlock` and so isn't excluded
                        /// by ours - could truncate and rewrite the file in that window. Check the opened file
                        /// right after opening: if the token no longer matches what we just opened, it cannot be trusted to
                        /// pin this read's generation, so fail close (the gates below skip both the Query
                        /// Condition Cache lookup and, per the bracketing check further down, its population).
                        if (!storage->use_table_fd && (current_file_version_settled || split_file)
                            && !fileCacheVersionTokenHoldsForReadBuffer(*read_buf, current_path, *current_file_cache_version))
                        {
                            if (split_file)
                                throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
                                    "File {} was modified while being read. Rerun the query", current_path);
                            current_file_version_settled = false;
                        }
                    }
                }
                catch (const Exception & e)
                {
                    skip_or_rethrow(e.code(), /*while_reading_data=*/ false);
                    continue;
                }

                checkTopKQueryConditionCacheKeyHolds(/*still_holds=*/ true);
            }

            size_t file_num = 0;
            if (storage->archive_info)
                file_num = storage->archive_info->paths_to_archives.size();  /// NOLINT(clang-analyzer-deadcode.DeadStores)
            else
                file_num = storage->paths.size();  /// NOLINT(clang-analyzer-deadcode.DeadStores)

            chassert(file_num > 0);

            /// For real local files, build a synthetic RelativePathWithMetadata so the
            /// format-level metadata cache (e.g. Parquet footer cache) is reachable. The
            /// "etag" is just any version identifier the cache compares for equality — for
            /// local files we use the precomputed `current_file_cache_version` (sub-second
            /// mtime + inode + size) so an in-place rewrite invalidates the cache even when
            /// the new file has the same length and is written within the same wall-clock
            /// second. Unlike the query condition cache below, the format metadata cache
            /// must remain available immediately after a write.
            std::optional<RelativePathWithMetadata> object_with_metadata;
            if (!storage->use_table_fd && !storage->archive_info && !current_path.empty()
                && current_file_size.has_value() && current_file_last_modified.has_value()
                && current_file_cache_version.has_value())
            {
                ObjectMetadata md;
                md.size_bytes = *current_file_size;
                md.last_modified = *current_file_last_modified;
                md.etag = *current_file_cache_version;
                /// The token identifies the content only once it has settled. The format metadata
                /// cache uses it regardless (see above), but the content caches, such as the columns
                /// cache, check `isEtagUsableAsCacheKey`.
                md.etag_is_strong = current_file_version_settled;
                object_with_metadata.emplace(current_path, std::move(md));
                /// The path of a local file is absolute, so it identifies the file on the server, which reads it with its
                /// own permissions. A settled version is checked on the opened file above.
                object_with_metadata->path_for_content_cache = current_path;
                object_with_metadata->credentials_identity_for_content_cache = String{};
                object_with_metadata->read_pinned_to_etag = true;
                if (auto table_uuid = getColumnsCacheTableUUIDOfExternalFile(storage->getStorageID()))
                {
                    object_with_metadata->storage_type_for_content_cache = ObjectStorageType::Local;
                    object_with_metadata->table_uuid_for_content_cache = *table_uuid;
                }
            }

            /// Consult the Query Condition Cache. If a previous query with the same predicate already
            /// determined that some row groups in this exact file version contain no matching rows,
            /// restrict the reader to the surviving row groups (or skip the whole file). This mirrors
            /// the object-storage read path (`StorageObjectStorageSource`). The file version token
            /// (`current_file_cache_version`, part of `object_with_metadata`) is folded into the cache
            /// key so an in-place rewrite yields a cache miss rather than stale results; the cache is
            /// bypassed entirely while the token has not settled and cannot prove a rewrite. Only
            /// formats that report buckets (Parquet row groups, Vortex row ranges) ever populate the
            /// cache, so other formats miss.
            /// A TopN read consults the cache only while `use_query_condition_cache_for_top_k` is on:
            /// the setting is documented to make TopK reads neither consult nor populate the query
            /// condition cache. With it on, a TopN read consults two keys: the plain predicate key, whose
            /// entries are written by threshold-oblivious reads and therefore apply to any read with the
            /// same predicate, and the TopK key of this query (see `TopKQueryConditionCacheKey`), whose
            /// entries only a previous run of the same TopN over the same file set could have written.
            /// A row group may be skipped iff either verdict excludes it.
            /// A statistics-only TopN read (`filter_rows = false`) is a plain read for the cache.
            FileBucketInfoPtr buckets_to_read;
            std::optional<UInt64> plain_condition_hash;
            if (format_filter_info && format_filter_info->condition_hash
                && (!format_filter_info->top_k_filter || !format_filter_info->top_k_filter->filter_rows
                    || getContext()->getSettingsRef()[Setting::use_query_condition_cache_for_top_k]))
                plain_condition_hash = format_filter_info->condition_hash;

            std::optional<UInt64> top_k_condition_hash = getTopKConditionHashForCurrentFile();

            QueryConditionCachePtr query_condition_cache;
            /// For a split file, the cache was consulted once for all buckets (see `ReadFromFile::trySplitSingleFile`).
            if (object_with_metadata.has_value() && current_file_version_settled && (plain_condition_hash || top_k_condition_hash)
                && query_condition_cache_table_id != UUIDHelpers::Nil && !split_file)
                query_condition_cache = getContext()->getQueryConditionCache();

            if (query_condition_cache)
            {
                const String cache_file_key = QueryConditionCache::makeFilePartName(current_path, *current_file_cache_version);
                /// One logical consultation, so it emits one `QueryConditionCacheHits` / `Misses` event
                /// however many keys are probed.
                std::optional<QueryConditionCache::MatchingMarks> matching_marks;
                auto merge_matching_marks = [&](std::optional<QueryConditionCache::MatchingMarks> marks)
                {
                    if (!marks)
                        return;
                    if (!matching_marks)
                        matching_marks = std::move(marks);
                    else if (matching_marks->size() == marks->size())
                        for (size_t i = 0; i < marks->size(); ++i)
                            (*matching_marks)[i] = (*matching_marks)[i] && (*marks)[i];
                };
                if (plain_condition_hash)
                    merge_matching_marks(query_condition_cache->read(
                        query_condition_cache_table_id, cache_file_key, *plain_condition_hash, /*increment_profile_events=*/false));
                if (top_k_condition_hash)
                {
                    auto marks = query_condition_cache->read(
                        query_condition_cache_table_id, cache_file_key, *top_k_condition_hash, /*increment_profile_events=*/false);
                    /// An entry that skips no row group beyond the plain verdict changes nothing, so it is not
                    /// used at all: a later change of a file then only invalidates the key, rather than failing
                    /// the query for an entry that did not matter.
                    bool skips_more = false;
                    if (marks)
                    {
                        if (!matching_marks)
                            skips_more = std::find(marks->begin(), marks->end(), false) != marks->end();
                        else if (matching_marks->size() == marks->size())
                            for (size_t i = 0; i < marks->size() && !skips_more; ++i)
                                skips_more = (*matching_marks)[i] && !(*marks)[i];
                    }
                    if (!skips_more)
                    {
                        marks.reset();
                    }
                    else
                    {
                        /// Paired with `checkTopKQueryConditionCacheKeyHolds`: the entry is used only if the key
                        /// has not been invalidated, and an invalidation after this point fails the query.
                        using State = TopKQueryConditionCacheKey::State;
                        auto expected = State::Valid;
                        if (!top_k_query_condition_cache_key->state.compare_exchange_strong(expected, State::Used)
                            && expected == State::Invalidated)
                            marks.reset();
                    }
                    merge_matching_marks(std::move(marks));
                }
                ProfileEvents::increment(matching_marks ? ProfileEvents::QueryConditionCacheHits : ProfileEvents::QueryConditionCacheMisses);

                if (matching_marks.has_value())
                {
                    const auto & marks = *matching_marks;
                    RowGroupIndices matching_row_groups;
                    for (size_t i = 0; i < marks.size(); ++i)
                        if (marks[i])
                            matching_row_groups.push_back(i);

                    LOG_DEBUG(
                        getLogger("StorageFile"),
                        "Query condition cache has dropped {}/{} row groups for condition {} in file {}.",
                        marks.size() - matching_row_groups.size(),
                        marks.size(),
                        top_k_condition_hash ? top_k_query_condition_cache_key->condition : format_filter_info->filter_actions_dag->dumpNames(),
                        current_path);

                    if (matching_row_groups.empty())
                    {
                        /// The whole file is known not to match the condition — skip it entirely.
                        read_buf.reset();
                        continue;
                    }

                    if (auto file_bucket_info = FormatFactory::instance().getFileBucketInfo(storage->format_name))
                    {
                        buckets_to_read = file_bucket_info->filterByMatchingRowGroups(matching_row_groups);
                        if (!buckets_to_read)
                        {
                            read_buf.reset();
                            continue;
                        }
                    }
                }
            }

            /// Made outside of the skip handling below: its errors do not belong to the contents of the file.
            AddingDefaultsTransform::GetExtraInputs hive_columns;
            if (columns_description.hasDefaults())
                hive_columns = HivePartitioningUtils::makePartitionColumnsForDefaults(
                    hive_partition_columns_read_by_defaults, current_path, storage->format_settings, getContext());

            /// Format construction may itself read file metadata/content (e.g. a Parquet footer)
            /// and fail on a broken file, so it is protected by the same skip handling as reading,
            /// except for the errors of its configuration - see `isErrorOfInputFileWhileCreatingFormat`.
            bool format_reads_input_while_created = false;
            ContextPtr format_context = getContext();
            InputFormatErrorsLoggerPtr errors_logger;
            if (getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files])
            {
                /// Whether the format has a random-access creator, which reads the input while the format
                /// is created, even when seeks are not allowed.
                FormatSettings format_settings_for_check = storage->format_settings ? *storage->format_settings : getFormatSettings(getContext());
                format_settings_for_check.seekable_read = true;
                format_reads_input_while_created
                    = FormatFactory::instance().checkIfFormatIsRandomAccessInput(storage->format_name, getContext(), format_settings_for_check);

                if (format_reads_input_while_created
                    && !getContext()->getSettingsRef()[Setting::input_format_record_errors_file_path].value.empty())
                {
                    /// The errors of such a format while it is created are attributed to the input file, but
                    /// `FormatFactory::getInput` also creates the logger of `input_format_record_errors_file_path`,
                    /// which opens its own file and creates an output format, which may run a schema query.
                    /// So the logger is created here, where its errors propagate, and not by `getInput`.
                    auto context_without_errors_logger = Context::createCopy(getContext());
                    context_without_errors_logger->setSetting("input_format_record_errors_file_path", String{});
                    format_context = context_without_errors_logger;
                    errors_logger = std::make_shared<InputFormatErrorsLogger>(getContext());
                }
            }

            try
            {
                if (object_with_metadata.has_value())
                {
                    input_format = FormatFactory::instance().getInputWithMetadata(
                        storage->format_name,
                        *read_buf,
                        block_for_format,
                        format_context,
                        max_block_size,
                        object_with_metadata,
                        storage->format_settings,
                        parser_shared_resources,
                        format_filter_info,
                        /*is_remote_fs=*/false,
                        CompressionMethod::None,
                        need_only_count);
                }
                else
                {
                    /// No usable metadata (e.g. archive entries, fd-backed storage, missing
                    /// stat info). Fall back to the regular creator — it doesn't trigger the
                    /// `getInputWithMetadata` chassert and the format-level metadata cache
                    /// just isn't consulted on this read.
                    input_format = FormatFactory::instance().getInput(
                        storage->format_name,
                        *read_buf,
                        block_for_format,
                        format_context,
                        max_block_size,
                        storage->format_settings,
                        parser_shared_resources,
                        format_filter_info,
                        /*is_remote_fs=*/false,
                        CompressionMethod::None,
                        need_only_count);
                }

                if (errors_logger)
                    input_format->setErrorsLogger(errors_logger);
                input_format->setBucketsToRead(split_file ? split_file->buckets.at(split_file_bucket) : buckets_to_read);
                input_format->setSerializationHints(serialization_hints);
                input_format->setMapColumnsReadByOneSide(map_columns_read_by_keys, map_columns_read_by_values);

                if (need_only_count)
                    input_format->needOnlyCount();

                QueryPipelineBuilder builder;
                builder.init(Pipe(input_format));

                if (columns_description.hasDefaults())
                {
                    builder.addSimpleTransform([&](const SharedHeader & header)
                    {
                        return std::make_shared<RowTransformTrackingErrors<AddingDefaultsTransform>>(
                            row_transform_failed, header, columns_description, *input_format, getContext(),
                            hive_partition_columns_read_by_defaults, hive_columns);
                    });
                }

                /// Add ExtractColumnsTransform to extract requested columns/subcolumns
                /// from chunk read by IInputFormat.
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<RowTransformTrackingErrors<ExtractColumnsTransform>>(row_transform_failed, header, requested_columns);
                });

                pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
                pipeline->disableProfileEventUpdate();
                reader = std::make_unique<PullingPipelineExecutor>(*pipeline);
            }
            catch (const Exception & e)
            {
                if (!isErrorOfInputFileWhileCreatingFormat(e, *read_buf, format_reads_input_while_created))
                    throw;
                skip_or_rethrow(e.code(), /*while_reading_data=*/ false);
                continue;
            }

            ProfileEvents::increment(ProfileEvents::EngineFileLikeReadFiles);
        }

        /// Whether the pipeline failed on something other than the contents of the file, whatever the code of the error.
        auto is_error_of_query = [&]
        {
            return row_transform_failed->load() || (input_format && input_format->isErrorOfExternalSchema());
        };

        Chunk chunk;
        bool pulled = false;
        try
        {
            pulled = reader->pull(chunk);
        }
        catch (const Exception & e)
        {
            /// The pipeline also runs the transforms of the rows read from the file. Their errors
            /// belong to the query, not to the file, even when their codes are those of a broken
            /// file - e.g. `CANNOT_PARSE_TEXT` from a conversion in a default expression.
            /// So do the errors of a schema that the format gets from a schema registry.
            if (is_error_of_query())
                throw;
            skip_or_rethrow(e.code(), /*while_reading_data=*/ true);
            continue;
        }
        catch (const std::exception & e)
        {
            /// The library that reads `Avro` files throws exceptions of its own type, which get the code `AVRO_EXCEPTION`
            /// when they are converted. The other ones (e.g. `std::bad_alloc`) get a code that is never skipped.
            if (is_error_of_query())
                throw;
            skip_or_rethrow(Exception(Exception::CreateFromSTDTag{}, e).code(), /*while_reading_data=*/ true);
            continue;
        }

        /// The format knows the rows of the file once it has read the file's metadata, so after the first pull.
        if (input_format)
            rows_to_read_counter.countFile(input_format->getApproxTotalRowsToRead());

        if (pulled)
        {
            UInt64 num_rows = chunk.getNumRows();
            total_rows_in_file += num_rows;
            size_t chunk_size = 0;
            size_t rows_read = 0;
            if (input_format && storage->format_name != "Distributed")
            {
                chunk_size = input_format->getApproxBytesReadForChunk();
                rows_read = input_format->getApproxRowsReadForChunk();
            }
            progress(rows_read ? rows_read : num_rows, chunk_size ? chunk_size : chunk.bytes());

            /// The order is important, hive partition columns must be added before virtual columns
            /// because they are part of the schema
            if (!hive_partition_columns_to_read_from_file_path.empty())
            {
                HivePartitioningUtils::addPartitionColumnsToChunk(
                    chunk,
                    hive_partition_columns_to_read_from_file_path,
                    current_path,
                    storage->format_settings,
                    getContext());
            }

            /// Enrich with virtual columns.
            VirtualColumnUtils::addRequestedFileLikeStorageVirtualsToChunk(
                chunk, requested_virtual_columns,
                {
                    .path = current_path,
                    .storage_id = storage->getStorageID(),
                    .size = current_file_size,
                    .filename = (filename_override.has_value() ? &filename_override.value() : nullptr),
                    .last_modified = current_file_last_modified,
                }, getContext(), storage->format_settings);

            if (lazy_row_index_registry)
            {
                /// Lazy materialization: append the `__global_row_index` column, which combines the
                /// index of the file within the query with the physical row number within the file.
                if (!current_file_index)
                {
                    /// `canUseLazyMaterialization` admits only plain local files, so the generation
                    /// token was computed right before this read opened the file.
                    if (!current_file_cache_version.has_value())
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Lazy materialization: no version token was captured for file {}", current_path);

                    /// The token was computed by a `stat` strictly before `createReadBuffer` opened the
                    /// file by path. If the file changed in that window (or during the read so far), the
                    /// token cannot pin the generation this read sees, and the lazy pass comparing
                    /// against it would prove nothing - fail close instead.
                    if (!fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version))
                        throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
                            "Lazy materialization: file {} was modified while being read. "
                            "Rerun the query, or disable the query_plan_optimize_lazy_materialization_for_file setting",
                            current_path);

                    current_file_index = lazy_row_index_registry->registerFile(
                        current_path,
                        *current_file_cache_version);
                }

                auto row_numbers_info = chunk.getChunkInfos().get<ChunkInfoRowNumbers>();
                if (!row_numbers_info)
                    /// Unreachable as long as `canUseLazyMaterialization` only admits the Parquet
                    /// format, whose reader always provides physical row numbers.
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Lazy materialization requires physical row numbers from the format reader, "
                        "but file {} (format {}) does not provide them. "
                        "Disable the query_plan_optimize_lazy_materialization_for_file setting to read such data.",
                        current_path, storage->format_name);

                const auto & applied_filter = row_numbers_info->applied_filter;
                size_t num_indices = applied_filter.has_value() ? applied_filter->size() : num_rows;
                if (row_numbers_info->row_num_offset + num_indices > LazyFileRegistry::MAX_ROWS_PER_FILE)
                    throw Exception(ErrorCodes::TOO_MANY_ROWS,
                        "File {} has too many rows for lazy materialization. "
                        "Disable the query_plan_optimize_lazy_materialization_for_file setting",
                        current_path);

                const UInt64 file_part = *current_file_index << LazyFileRegistry::ROW_INDEX_BITS;
                auto row_index_column = ColumnUInt64::create();
                auto & row_index_data = row_index_column->getData();
                row_index_data.reserve(num_rows);
                for (size_t i = 0; i < num_indices; ++i)
                {
                    if (!applied_filter.has_value() || (*applied_filter)[i])
                        row_index_data.push_back(file_part | (row_numbers_info->row_num_offset + i));
                }

                if (row_index_column->size() != num_rows)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Row numbers of a chunk are inconsistent with the number of rows: {} != {} (file {})",
                        row_index_column->size(), num_rows, current_path);

                chunk.addColumn(std::move(row_index_column));
            }

            return chunk;
        }

        /// The rows that the format read after its last chunk, but returned in no chunk, e.g. the last row groups of
        /// a Parquet file, if `PREWHERE` filtered out all their rows.
        if (input_format)
        {
            auto [rows_read, bytes_read] = input_format->getApproxRowsAndBytesReadAfterLastChunk();
            if (rows_read || bytes_read)
                progress(rows_read, bytes_read);
        }

        /// Read only once for file descriptor.
        if (storage->use_table_fd)
            finished_generate = true;

        /// A source reading a bucket of a split file has seen only some of its rows.
        if (input_format && storage->format_name != "Distributed" && getContext()->getSettingsRef()[Setting::use_cache_for_count_from_files]
            && (!format_filter_info || !format_filter_info->hasFilter()) && !input_format->isMinMaxFromStatisticsApplied()
            && !split_file)
            addNumRowsToCache(current_archive_entry_cache_key.value_or(current_path), total_rows_in_file);

        total_rows_in_file = 0;

        /// Populate the Query Condition Cache with the row groups that produced no matching rows,
        /// so subsequent queries with the same predicate can skip them. Mirrors the write path in
        /// `StorageObjectStorageSource`. Gated on a real local file with a settled version token
        /// (an unsettled token cannot prove a later rewrite, so caching would risk stale results)
        /// and a deterministic single-output predicate (`condition_hash`). Only Parquet and Vortex report
        /// matched buckets; other formats return `nullopt` here and are silently skipped. The
        /// re-stat bracket closes the window opened right after `createReadBuffer`: a rewrite that
        /// happens while this file was being read would otherwise let a version token, still valid
        /// at open time, get written together with row groups derived from bytes it no longer
        /// describes.
        /// TopN dynamic filtering makes the matched buckets threshold-dependent rather than a
        /// predicate-only verdict: a row group can end up empty (hence "unmatched") only because the
        /// running `__topKFilter` threshold - established from the rows of *all* files this query
        /// reads - had already excluded its rows. Such an entry must never land under the plain
        /// predicate key, where it would poison a later plain read, a read with a different `LIMIT`
        /// or sort direction, or a read of only one file of the glob. It is written under the TopK
        /// key instead (`TopKQueryConditionCacheKey`), which only the same TopN over the same file
        /// set and the same file versions consults. There it is sound: the threshold only ever
        /// tightens towards the final one and `__topKFilter` keeps ties, so a row group that returned
        /// no row, or whose best returned value sorts strictly beyond the threshold, holds no row of
        /// the result - a rerun reading only the other row groups finds the same top-K. The rows of
        /// this file may still wait for the sorting transforms, so the verdict is made only when the
        /// source is destroyed, against the final threshold (see `writePendingTopKQueryConditionCacheEntries`).
        /// A cancelled read may stop before it has seen every row group, and the ones it has not
        /// read report no matching rows either, so it writes nothing.
        if (input_format && current_file_cache_version.has_value() && top_k_query_condition_cache_key)
            checkTopKQueryConditionCacheKeyHolds(fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version));

        if (input_format && split_file)
        {
            finishReadingSplitFileBucket();

            /// Only the reader of one of the buckets has recorded the statistics, the others do nothing here.
            if (current_file_cache_version.has_value() && current_file_version_settled && !isCancelled() && format_filter_info
                && getContext()->getSettingsRef()[Setting::use_parquet_metadata_cache])
            {
                if (fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version))
                    input_format->cacheFilterColumnStatistics();
            }
        }
        else if (input_format && current_file_cache_version.has_value() && current_file_version_settled && !isCancelled() && format_filter_info
            && fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version))
        {
            try
            {
                auto buckets_opt = input_format->getMatchedBuckets();
                const String cache_file_key = QueryConditionCache::makeFilePartName(current_path, *current_file_cache_version);
                if (buckets_opt.has_value() && format_filter_info->top_k_filter && format_filter_info->top_k_filter->filter_rows)
                {
                    if (getTopKConditionHashForCurrentFile())
                        pending_top_k_query_condition_cache_entries.push_back(PendingTopKQueryConditionCacheEntry{
                            .cache_file_key = cache_file_key,
                            .total_row_groups = buckets_opt->second,
                            .matched_row_groups = std::move(buckets_opt->first),
                            .best_values = input_format->getTopKBestValuesOfBuckets()});
                }
                else if (buckets_opt.has_value() && format_filter_info->condition_hash)
                {
                    writeQueryConditionCacheEntry(
                        query_condition_cache_table_id,
                        cache_file_key,
                        *format_filter_info->condition_hash,
                        format_filter_info->filter_actions_dag->dumpNames(),
                        buckets_opt->second,
                        std::unordered_set<size_t>(buckets_opt->first.begin(), buckets_opt->first.end()),
                        getContext());
                }

                if (getContext()->getSettingsRef()[Setting::use_parquet_metadata_cache])
                    input_format->cacheFilterColumnStatistics();
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("StorageFile"), "Failed to write to query condition cache");
            }
        }

        /// Close file prematurely if stream was ended.
        reader.reset();
        pipeline = nullptr;
        input_format.reset();
        current_file_index.reset();

        if (files_iterator->isReadFromArchive() && !files_iterator->isSingleFileReadFromArchive())
        {
            try
            {
                if (file_enumerator)
                {
                    if (!file_enumerator->nextFile())
                        file_enumerator = nullptr;
                }
                else
                {
                    file_enumerator = archive_reader->nextFile(takeArchiveEntryReadBuffer(std::move(read_buf), archive_entry_read_buf));
                }
            }
            catch (const Exception & e)
            {
                /// Corruption discovered while seeking the next entry after a successfully
                /// read one: abandon the rest of the archive.
                skip_archive_or_rethrow(e.code());
            }
        }

        if (!split_file)
            read_buf.reset();
        archive_entry_read_buf.reset();
    }

    return {};
}

void StorageFileSource::finishReadingSplitFileBucket()
{
    /// The other row groups of the file belong to the other buckets, so they must not be recorded as
    /// having no matching rows until those buckets are read too. A row group that was
    /// not assigned to any bucket was skipped by the query condition cache entry for the same condition.
    bool can_write = !isCancelled() && format_filter_info && format_filter_info->condition_hash && current_file_version_settled
        && query_condition_cache_table_id != UUIDHelpers::Nil;
    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> buckets_opt;
    if (can_write)
    {
        /// Re-stat, to not write an entry derived from bytes the version token no longer describes.
        if (fileCacheVersionTokenStillHolds(current_path, *current_file_cache_version))
            buckets_opt = input_format->getMatchedBuckets();
        can_write = buckets_opt.has_value();
    }

    size_t total_row_groups = 0;
    std::unordered_set<size_t> matched_row_groups;
    {
        std::lock_guard lock(split_file->mutex);
        if (can_write && split_file->can_write_query_condition_cache)
        {
            split_file->total_row_groups = buckets_opt->second;
            split_file->matched_row_groups.insert(buckets_opt->first.begin(), buckets_opt->first.end());
        }
        else
        {
            split_file->can_write_query_condition_cache = false;
        }

        ++split_file->buckets_read;
        if (split_file->buckets_read < split_file->buckets.size() || !split_file->can_write_query_condition_cache)
            return;

        total_row_groups = split_file->total_row_groups;
        matched_row_groups = std::move(split_file->matched_row_groups);
    }

    writeQueryConditionCacheEntry(
        query_condition_cache_table_id,
        QueryConditionCache::makeFilePartName(current_path, *current_file_cache_version),
        *format_filter_info->condition_hash,
        format_filter_info->filter_actions_dag->dumpNames(),
        total_row_groups,
        matched_row_groups,
        getContext());
}

std::optional<UInt64> StorageFileSource::getTopKConditionHashForCurrentFile() const
{
    if (!top_k_query_condition_cache_key || !current_file_cache_version.has_value()
        || top_k_query_condition_cache_key->isInvalidated())
        return {};

    /// The key covers the version token each file had when the key was made. A file that has changed
    /// since then is read in a version the key does not describe.
    auto it = top_k_query_condition_cache_key->file_version_tokens.find(current_path);
    if (it == top_k_query_condition_cache_key->file_version_tokens.end() || it->second != *current_file_cache_version)
        return {};

    return top_k_query_condition_cache_key->condition_hash;
}

void StorageFileSource::checkTopKQueryConditionCacheKeyHolds(bool still_holds) const
{
    if (!top_k_query_condition_cache_key)
        return;

    /// The entries under the key record which row groups hold no row of the result for the files in
    /// the versions the key was made for. Once a file is read in another version, the threshold comes
    /// from other rows, and a row group another file skipped by such an entry may hold rows of the
    /// result. The file may also have been rewritten while it was read, or have disappeared or been
    /// emptied before its turn (and then be skipped). Only files the query reaches matter: a file its
    /// `_path` / `_file` filter excludes does not contribute to the threshold.
    const auto & tokens = top_k_query_condition_cache_key->file_version_tokens;
    auto it = tokens.find(current_path);
    bool holds = still_holds && current_file_cache_version.has_value()
        && it != tokens.end() && it->second == *current_file_cache_version;
    /// Armed, this stands in for a file rewritten after the key was made and after an entry was used.
    fiu_do_on(FailPoints::file_top_k_query_condition_cache_inject_file_change,
    {
        if (top_k_query_condition_cache_key->state.load() == TopKQueryConditionCacheKey::State::Used)
            holds = false;
    });
    if (holds)
        return;

    if (top_k_query_condition_cache_key->state.exchange(TopKQueryConditionCacheKey::State::Invalidated)
        == TopKQueryConditionCacheKey::State::Used)
        throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
            "File {} was modified while the query was running, after the query condition cache had been used for the "
            "`ORDER BY ... LIMIT` read of its files. Rerun the query",
            current_path);
}

void StorageFileSource::onFinish() { parser_shared_resources->finishStream(); }

void StorageFileSource::addNumRowsToCache(const String & path, size_t num_rows) const
{
    if (!canUseNumRowsFromSchemaCache(storage->format_settings, getContext()))
        return;

    auto key = getKeyForSchemaCache(path, storage->format_name, storage->format_settings, getContext());
    StorageFile::getSchemaCache(getContext()).addNumRows(key, num_rows, num_rows_cache_header_hash);
}

std::optional<size_t> StorageFileSource::tryGetNumRowsFromCache(const String & path, time_t last_mod_time) const
{
    if (!canUseNumRowsFromSchemaCache(storage->format_settings, getContext()))
        return std::nullopt;

    auto & schema_cache = StorageFile::getSchemaCache(getContext());
    auto key = getKeyForSchemaCache(path, storage->format_name, storage->format_settings, getContext());
    auto get_last_mod_time = [&]() -> std::optional<time_t>
    {
        return last_mod_time;
    };

    return schema_cache.tryGetNumRows(key, get_last_mod_time, num_rows_cache_header_hash);
}

bool ReadFromFile::supportsTopKDynamicFilter(const ColumnWithTypeAndName & sort_column) const
{
    if (!formatSupportsTopKDynamicFilter(
            storage->format_name, sort_column.type, storage->format_settings ? *storage->format_settings : getFormatSettings(getContext())))
        return false;

    if (info.formatReadsHivePartitionColumns())
        return false;

    /// The output header of this step is broader than what the format reads: `prepareReadingFromFormat`
    /// appends Hive partition columns (taken from the file path) and virtual columns (`_path`,
    /// `_file`, ...) after the format has produced its chunk, while the Parquet reader is built on
    /// `format_header` and only sees the physical file columns. Arming the filter for a sort key
    /// the reader cannot see would give no pruning but still pay its side effects (offset-index
    /// prefetches for every column, no query condition cache writes), so gate on `format_header`.
    const auto * format_column = info.format_header.findByName(sort_column.name);
    if (!format_column || !format_column->type->equals(*sort_column.type))
        return false;

    /// Being in `format_header` is still not the same as "what the reader read is what the query
    /// sorts by": `format_header` lists the query-schema columns, and a column carrying a
    /// `DEFAULT` / `MATERIALIZED` / `ALIAS` expression is recomputed *above* the format by
    /// `AddingDefaultsTransform` for every value the reader reported as missing - a column absent
    /// from this particular file (the reader fills type defaults), or a `NULL` read into a
    /// non-`Nullable` column. The threshold the sorting transforms publish then comes from the
    /// recomputed values while the reader compares its own placeholders against it, which can drop
    /// rows that belong to the top-K. A column with no default expression is never rewritten above
    /// the reader, so for it the two values always agree.
    return !info.columns_description.hasDefault(sort_column.name) && !info.defaultsDependOnTheirBlock(getContext());
}

bool ReadFromFile::canSkipDataByFilterOn(const ColumnWithTypeAndName & column) const
{
    /// The filter is not passed to the format then, see `initializePipeline`.
    if (getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files])
        return false;

    const auto settings = storage->format_settings ? *storage->format_settings : getFormatSettings(getContext());
    return formatSkipsDataByStatistics(storage->format_name, settings) && info.canSkipDataByStatisticsOf(column);
}

bool ReadFromFile::supportsMinMaxFromStatistics() const
{
    return (boost::iequals(storage->format_name, "Parquet") || boost::iequals(storage->format_name, "Vortex")) && !storage->archive_info
        && !need_only_count && !filter_actions_dag && !query_info.prewhere_info && !query_info.row_level_filter
        && info.formatReturnsColumnsUnchanged(*getOutputHeader());
}

void ReadFromFile::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const ActionsDAG::Node * predicate = nullptr;
    if (filter_actions_dag)
        predicate = filter_actions_dag->getOutputs().at(0);

    if (formatNeedsEagerKeyConditionSets(storage->format_name))
        prepareEagerKeyConditionSets(
            filter_actions_dag,
            storage_snapshot, info.source_header,
            query_info.prewhere_info, query_info.row_level_filter, getContext());

    createIterator(predicate);
}

void ReadFromFile::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    info = updateFormatPrewhereInfo(info, prewhere_info_value);
    query_info.prewhere_info = prewhere_info_value;
    output_header = std::make_shared<const Block>(info.source_header);
}

bool ReadFromFile::canRemoveUnusedColumns() const
{
    return canRemoveUnusedPrewhereInputsFromFormatInfo(info, query_info.row_level_filter);
}

ReadFromFile::RemoveUnusedColumnsResult
ReadFromFile::removeUnusedColumns(
    const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & /*inputs*/)
{
    auto dropped_output_positions = removeUnusedPrewhereInputsFromFormatInfo(info, query_info.row_level_filter, unneeded_output_positions);
    if (!dropped_output_positions)
        return {};

    query_info.prewhere_info = info.prewhere_info;
    output_header = std::make_shared<const Block>(info.source_header);
    return {true, std::move(*dropped_output_positions)};
}

bool ReadFromFile::canUseLazyMaterialization() const
{
    if (need_only_count)
        return false;

    /// The lazy pass reads the rows recorded by the main pass and cannot skip a file that turns out
    /// to be broken only there without breaking the alignment of the main and the lazy rows.
    if (getContext()->getSettingsRef()[Setting::engine_file_skip_failed_data_files])
        return false;

    /// The global row index requires per-row file row numbers (ChunkInfoRowNumbers), and the lazy
    /// branch requires reading an explicit set of rows (FormatFilterInfo::rows_to_read).
    /// Only the Parquet and Vortex readers support both.
    if (!boost::iequals(storage->format_name, "Parquet")
        && !boost::iequals(storage->format_name, "Vortex"))
        return false;

    /// A file descriptor (e.g. stdin) is consumed by the main read and cannot be reopened.
    if (storage->use_table_fd)
        return false;

    /// An archive entry has no generation token of its own (the `stat`-based token describes the
    /// archive, not the entry) and is read through a decompressing stream without random access.
    if (storage->archive_info.has_value())
        return false;

    /// With distributed processing the file paths arrive from the initiator at run time and the
    /// plan of this worker must stay serializable and single-pass.
    if (storage->distributed_processing)
        return false;

    /// Files are renamed after the main pass finishes reading them (--rename_files_after_processing),
    /// so the lazy pass would not find them at the recorded paths.
    if (!storage->file_renamer.isEmpty())
        return false;

    /// The lazy pass reopens every path and uses the physical row positions from the main pass.
    /// Pipes and pseudo-files are single-pass streams, so their `stat` tokens cannot establish
    /// that the second read sees the same data.
    for (const auto & path : paths_snapshot)
    {
        struct stat file_stat{};
        if (0 != platformStat(path, file_stat))
            throw ErrnoException(ErrorCodes::CANNOT_STAT, "Cannot stat file {}", path);

        if (!S_ISREG(file_stat.st_mode))
            return false;
    }

    /// The lazy pass rereads the surviving rows by their physical positions, which needs random
    /// access to the raw file; a compression wrapper reads only sequentially.
    for (const auto & path : paths_snapshot)
        if (chooseCompressionMethod(path, storage->compression_method) != CompressionMethod::None)
            return false;

    return true;
}

std::unique_ptr<LazilyReadFromFile> ReadFromFile::keepOnlyRequiredColumnsAndCreateLazyReadStep(const NameSet & required_names)
{
    /// A row policy is not part of `info`, but the source evaluates it in the main pass via
    /// `FormatFilterInfo`, so its input columns must not be deferred to the lazy branch.
    NameSet names_to_keep = required_names;
    if (query_info.row_level_filter)
        for (const auto & column : query_info.row_level_filter->actions.getRequiredColumns())
            names_to_keep.insert(column.name);

    auto lazy_info = splitLazilyReadColumnsFromFormatInfo(info, names_to_keep);
    if (!lazy_info)
        return {};

    output_header = std::make_shared<const Block>(info.source_header);

    NameSet lazy_names;
    for (const auto & column : lazy_info->source_header)
        lazy_names.insert(column.name);
    std::erase_if(required_source_columns, [&](const String & name) { return lazy_names.contains(name); });

    lazy_row_index_registry = std::make_shared<LazyFileRegistry>();

    auto lazy_source_header = std::make_shared<const Block>(lazy_info->source_header);
    auto lazy_step = std::make_unique<LazilyReadFromFile>(
        std::move(lazy_source_header),
        storage,
        std::move(*lazy_info),
        getContext(),
        max_block_size);

    return lazy_step;
}

void StorageFile::checkAccessForWritingFiles(const ContextPtr & context)
{
    const auto access = context->getAccess();
    access->checkAccessWithFilter(AccessType::WRITE, toStringSource(AccessTypeObjects::Source::FILE), /* filter */ "");

    /// The readonly gate does not refuse `WRITE` on a source, which also authorizes `BACKUP` destinations.
    const auto & params = access->getParams();
    if (!params.readonly || params.full_access)
        return;
    if (params.interface == ClientInfo::Interface::HTTP && params.http_method == ClientInfo::HTTPMethod::GET)
        throw Exception(ErrorCodes::READONLY,
            "{}: Cannot execute query in readonly mode. "
            "For queries over HTTP, method GET implies readonly. "
            "You should use method POST for modifying queries", access->getUserName());
    throw Exception(ErrorCodes::READONLY, "{}: Cannot execute query in readonly mode", access->getUserName());
}

void StorageFile::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    /// A storage carrying a renaming rule renames the files it read once its readers are destroyed
    /// (`StorageFileSource::beforeDestroy`), so reading it needs `WRITE` on the source besides `READ`.
    /// This context is the reading query's, not that of the query which built the storage.
    if (!file_renamer.isEmpty())
        checkAccessForWritingFiles(context);

    if (distributed_processing && context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions])
        num_streams = clampClusterFunctionNumStreams(
            context->getSettingsRef()[Setting::max_streams_for_files_processing_in_cluster_functions]);

    if (use_table_fd)
    {
        std::lock_guard lock{paths_mutex};
        paths = {""};   /// when use fd, paths are empty
    }

    auto this_ptr = std::static_pointer_cast<StorageFile>(shared_from_this());

    auto read_from_format_info = prepareReadingFromFormat(
        column_names,
        storage_snapshot,
        context,
        supportsSubsetOfColumns(context),
        /*supports_tuple_elements=*/ supports_prewhere,
        PrepareReadingFromFormatHiveParams {file_columns, hive_partition_columns_to_read_from_file_path.getNameToTypeMap()});

    if (query_info.prewhere_info)
        read_from_format_info = updateFormatPrewhereInfo(read_from_format_info, query_info.prewhere_info);

    bool need_only_count = (query_info.optimize_trivial_count || (read_from_format_info.requested_columns.empty() && !read_from_format_info.prewhere_info))
        && context->getSettingsRef()[Setting::optimize_count_from_files]
        && !query_info.row_level_filter
        && !VirtualColumnUtils::hasRowDependentVirtualColumns(read_from_format_info.requested_virtual_columns);

    auto reading = std::make_unique<ReadFromFile>(
        column_names,
        query_info,
        storage_snapshot,
        context,
        std::move(this_ptr),
        std::move(read_from_format_info),
        need_only_count,
        max_block_size,
        num_streams);

    query_plan.addStep(std::move(reading));
}

void ReadFromFile::createIterator(const ActionsDAG::Node * predicate)
{
    if (files_iterator)
        return;

    files_iterator = std::make_shared<StorageFileSource::FilesIterator>(
        paths_snapshot,
        storage->archive_info,
        predicate,
        storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList(),
        info.hive_partition_columns_to_read_from_file_path,
        context,
        storage->distributed_processing,
        storage->archive_info && storage->archive_info->isSingleFileRead() ? storage->archive_info->path_in_archive : String{},
        storage->format_settings);
}

StorageFileSource::TopKQueryConditionCacheKeyPtr ReadFromFile::makeTopKQueryConditionCacheKey() const
{
    const auto & settings = getContext()->getSettingsRef();
    if (!top_k_filter || !settings[Setting::use_query_condition_cache] || !settings[Setting::use_query_condition_cache_for_top_k])
        return {};

    if (!top_k_filter->filter_rows)
        return {};

    /// Only plain local files have version tokens. A table without a UUID (the `file` table function, or a
    /// `File` table in a database without UUIDs) keeps its entries under a synthetic `table_id`
    /// (see `QueryConditionCache::getTableIdForFileEntries`), which partitions the TopK entries as well.
    /// With distributed processing the files arrive from the initiator at run time.
    if (storage->use_table_fd || storage->archive_info || storage->distributed_processing)
        return {};

    /// The rows the reader drops besides those of the TopN filter must be dropped by a condition the
    /// key covers, and so must the rows the filter drops after the format, which do not make the threshold.
    /// So the key covers the whole filter of the step and a PREWHERE collected with it, not only the part
    /// pushed into the format (without the conjuncts on virtual and hive partition columns).
    /// Without any of them nothing else drops rows. A row policy is covered by neither.
    if (query_info.row_level_filter)
        return {};

    if (std::ranges::any_of(top_k_filter->columns_deciding_threshold, [&](const String & name) { return info.hasDefaultOfColumnOrParent(name); }))
        return {};

    auto key = std::make_shared<StorageFileSource::TopKQueryConditionCacheKey>();
    size_t condition_hash = 0;
    if (filter_actions_dag)
    {
        auto filter_condition_hash = FormatFilterInfo::computeConditionHash(*filter_actions_dag, query_info.prewhere_info, getContext());
        if (!filter_condition_hash)
            return {};
        condition_hash = *filter_condition_hash;
        key->condition = filter_actions_dag->dumpNames() + ", ";
    }
    else if (!query_info.prewhere_info)
        condition_hash = queryConditionCacheHash(0, queryConditionCacheSettingsSalt(settings) ^ fileFormatPruningSettingsSalt(settings));
    else
        return {};

    key->condition += fmt::format("TopK by {}", top_k_filter->column_name);

    /// The threshold of the TopN filter comes from the rows of every file of the query: a file
    /// that loses rows or is rewritten can loosen it, and a row group skipped under the old
    /// threshold may then hold rows of the result. So the key covers the version tokens of all
    /// files. Only the files the query reads matter, which a `_path` / `_file` filter can narrow down.
    Strings paths = files_iterator->tryGetFiles().value_or(paths_snapshot);
    SipHash files_hash;
    for (const auto & path : paths)
    {
        struct stat file_stat{};
        PlatformFileVersion file_version;
        if (0 != platformStat(path, file_stat) || !S_ISREG(file_stat.st_mode) || 0 != platformFileVersion(path, file_version))
            return {};

        String token = computeFileCacheVersionToken(file_version);
        files_hash.update(path.size());
        files_hash.update(path);
        files_hash.update(token.size());
        files_hash.update(token);
        key->file_version_tokens.emplace(path, std::move(token));
    }

    /// The filter can depend on `_table`, which is not covered by the `table_id`: tables without a UUID share
    /// the synthetic `table_id` of their files, and a table with a UUID keeps it on `RENAME`. So the key
    /// covers the name the reader materializes as `_table`.
    const String table_name = storage->getStorageID().getTableName();
    SipHash table_name_hash;
    table_name_hash.update(table_name.size());
    table_name_hash.update(table_name);

    /// The key covers the whole filter including the conjuncts on hive partition columns, and whether a column
    /// is read from the path or from the file depends on `use_hive_partitioning` of the query that created the
    /// storage (for the `file` table function it is created per query), which the `table_id` does not cover.
    SipHash hive_columns_hash;
    for (const auto & column : storage->hive_partition_columns_to_read_from_file_path)
    {
        hive_columns_hash.update(column.name.size());
        hive_columns_hash.update(column.name);
        const String type_name = column.type->getName();
        hive_columns_hash.update(type_name.size());
        hive_columns_hash.update(type_name);
    }

    boost::hash_combine(condition_hash, top_k_filter->plan_hash);
    boost::hash_combine(condition_hash, files_hash.get64());
    boost::hash_combine(condition_hash, table_name_hash.get64());
    boost::hash_combine(condition_hash, hive_columns_hash.get64());
    key->condition_hash = condition_hash;
    return key;
}

StorageFileSource::SplitFilePtr ReadFromFile::trySplitSingleFile(
    const FormatFilterInfoPtr & format_filter_info, const UUID & query_condition_cache_table_id, RWLockImpl::LockHolder & read_lock) const
{
    const auto & context = getContext();

    /// `parallelize_output_from_storages = 0` asks to read a file by a single stream. A TopN read and
    /// lazy materialization keep per-file state, that would have to be shared between the buckets.
    /// Counting rows and taking min / max from statistics read only the metadata.
    if (max_num_streams < 2 || need_only_count || format_filter_info->min_max_from_statistics
        || top_k_filter || lazy_row_index_registry
        || !context->getSettingsRef()[Setting::parallelize_output_from_storages]
        || context->getSettingsRef()[Setting::engine_file_skip_failed_data_files]
        || storage->use_table_fd || storage->archive_info || storage->distributed_processing
        || !FormatFactory::instance().checkIfFormatHasSplitter(storage->format_name)
        || !storage->parallelizeOutputAfterReading(context))
        return nullptr;

    /// The files left after filtering by `_path` and `_file`, if known in advance.
    auto files = files_iterator->tryGetFiles();
    if (!files || files->size() != 1)
        return nullptr;
    const String & path = files->front();

    /// The buckets are read by seeking, which is not possible in a compressed file.
    if (chooseCompressionMethod(path, storage->compression_method) != CompressionMethod::None)
        return nullptr;

    /// Wait for a concurrent `INSERT` to finish writing the file (including the footer) before reading
    /// its metadata, as the sources do. The caller keeps the lock until the sources take their own.
    read_lock = storage->lockRwlock(RWLockImpl::Read, context);

    /// A file that has disappeared is handled by the source, according to `engine_file_empty_if_not_exists`.
    struct stat file_stat{};
    PlatformFileVersion file_version;
    if (0 != platformStat(path, file_stat) || !S_ISREG(file_stat.st_mode) || file_stat.st_size == 0
        || 0 != platformFileVersion(path, file_version))
        return nullptr;

    auto split_file = std::make_shared<StorageFileSource::SplitFile>();
    split_file->path = path;
    split_file->file_cache_version = computeFileCacheVersionToken(file_version);

    auto read_buf = createReadBuffer(path, file_stat, /*use_table_fd=*/ false, /*table_fd=*/ -1, storage->compression_method, context);
    /// The file may have been rewritten between `stat` and opening it, then the version token does not
    /// describe what we read. Every source checks the token again when it opens the file.
    if (!fileCacheVersionTokenStillHolds(path, split_file->file_cache_version))
        return nullptr;

    /// The same metadata cache key as `StorageFileSource::generate` uses.
    ObjectMetadata object_metadata;
    object_metadata.size_bytes = file_stat.st_size;
    object_metadata.last_modified = Poco::Timestamp::fromEpochTime(file_stat.st_mtime);
    object_metadata.etag = split_file->file_cache_version;
    std::optional<RelativePathWithMetadata> object_with_metadata(std::in_place, path, std::move(object_metadata));

    static constexpr size_t split_file_buckets_per_stream = 4;
    split_file->buckets = FormatFactory::instance().getSplitter(storage->format_name)->splitForParallelReading(
        max_num_streams * split_file_buckets_per_stream,
        *read_buf,
        storage->format_settings ? *storage->format_settings : getFormatSettings(context),
        object_with_metadata,
        context);
    if (split_file->buckets.size() < 2)
        return nullptr;

    /// Consult the query condition cache once for the whole file, rather than in every source, and drop
    /// the row groups it knows to have no matching rows. See the comments in `StorageFileSource::generate`.
    if (format_filter_info->condition_hash && isFileCacheVersionTokenSettled(file_version.mtime_sec) && query_condition_cache_table_id != UUIDHelpers::Nil)
    {
        if (auto query_condition_cache = context->getQueryConditionCache())
        {
            auto matching_marks = query_condition_cache->read(
                query_condition_cache_table_id,
                QueryConditionCache::makeFilePartName(path, split_file->file_cache_version),
                *format_filter_info->condition_hash,
                /*increment_profile_events=*/ false);

            RowGroupIndices matching_row_groups;
            VectorWithMemoryTracking<FileBucketInfoPtr> buckets;
            if (matching_marks)
            {
                for (size_t i = 0; i < matching_marks->size(); ++i)
                    if ((*matching_marks)[i])
                        matching_row_groups.push_back(i);

                for (const auto & bucket : split_file->buckets)
                    if (auto filtered_bucket = bucket->filterByMatchingRowGroups(matching_row_groups))
                        buckets.push_back(std::move(filtered_bucket));

                /// No row group of the file can match: do not split it. Its only source then skips it by the
                /// same cache entry (and counts it), and still finalizes the file, e.g. renames it according
                /// to `rename_files_after_processing`, which is done when a source is destroyed.
                if (buckets.empty())
                    return nullptr;
            }

            ProfileEvents::increment(matching_marks ? ProfileEvents::QueryConditionCacheHits : ProfileEvents::QueryConditionCacheMisses);

            if (matching_marks)
            {
                LOG_DEBUG(
                    getLogger("StorageFile"),
                    "Query condition cache has dropped {}/{} row groups for condition {} in file {}.",
                    matching_marks->size() - matching_row_groups.size(),
                    matching_marks->size(),
                    format_filter_info->filter_actions_dag->dumpNames(),
                    path);

                /// The readers of the buckets count as pruned only the row groups of their own buckets. When the
                /// file is not split, the row groups dropped here count as pruned too, by its only reader.
                /// Only Parquet has a splitter.
                ProfileEvents::increment(ProfileEvents::ParquetPrunedRowGroups, matching_marks->size() - matching_row_groups.size());

                /// Fewer buckets may be left, and they are still read as a split file.
                split_file->buckets = std::move(buckets);
            }
        }
    }

    return split_file;
}

void ReadFromFile::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    createIterator(nullptr);

    size_t num_streams = max_num_streams;

    size_t files_to_read = 0;
    if (storage->archive_info)
        files_to_read = storage->archive_info->paths_to_archives.size();
    else
        files_to_read = paths_snapshot.size();

    if (max_num_streams > files_to_read)
        num_streams = files_to_read;

    auto ctx = getContext();

    /// Set total number of bytes to process. For progress bar.
    auto progress_callback = ctx->getFileProgressCallback();

    if (progress_callback && !storage->archive_info)
        progress_callback(FileProgress(0, storage->total_bytes_to_read));

    /// With `engine_file_skip_failed_data_files`, no condition of the query is evaluated by the input
    /// format, so that every error raised by the format can be attributed to the file - see
    /// `StorageFile::supportsPrewhere`. The filter of the step is evaluated after the read anyway: it is
    /// passed to the format only to skip data early.
    const bool skip_failed_data_files = ctx->getSettingsRef()[Setting::engine_file_skip_failed_data_files];
    if (skip_failed_data_files && (query_info.prewhere_info || query_info.row_level_filter))
        /// The query was planned with settings in which the setting was disabled, e.g. it is enabled
        /// only in the `SETTINGS` of a subquery.
        throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
            "Setting engine_file_skip_failed_data_files cannot be used when a PREWHERE or a row policy is evaluated "
            "while reading the file. Enable it for the whole query, or use WHERE instead of PREWHERE");

    auto format_filter_info = std::make_shared<FormatFilterInfo>(
        skip_failed_data_files ? nullptr : info.getFormatFilter(filter_actions_dag),
        ctx, nullptr, query_info.row_level_filter, query_info.prewhere_info);
    format_filter_info->need_row_numbers
        = lazy_row_index_registry != nullptr || VirtualColumnUtils::hasRowDependentVirtualColumns(info.requested_virtual_columns);
    format_filter_info->top_k_filter = top_k_filter;
    format_filter_info->min_max_from_statistics = read_min_max_from_statistics && supportsMinMaxFromStatistics();
    format_filter_info->keep_filter_column_statistics = format_filter_info->filter_actions_dag && !storage->use_table_fd && !storage->archive_info
        && ctx->getSettingsRef()[Setting::use_parquet_metadata_cache];
    auto top_k_query_condition_cache_key = makeTopKQueryConditionCacheKey();
    if (top_k_query_condition_cache_key)
    {
        /// The verdicts written under the key also cover row groups whose rows were all returned
        /// before the threshold got tight enough to drop them.
        auto top_k_filter_tracking_best_values = std::make_shared<FormatTopKFilterInfo>(*top_k_filter);
        top_k_filter_tracking_best_values->track_row_group_best_values = true;
        format_filter_info->top_k_filter = std::move(top_k_filter_tracking_best_values);
    }

    /// Derived from the snapshot the query is planned against, not from the live metadata, so a concurrent
    /// `ALTER` cannot make this query write entries under the identity of the altered table.
    /// The format settings of the storage are fixed at `CREATE`.
    UUID query_condition_cache_table_id = UUIDHelpers::Nil;
    if (format_filter_info->condition_hash || top_k_query_condition_cache_key)
        query_condition_cache_table_id = QueryConditionCache::getTableIdForFileEntries(
            storage->getStorageID().uuid,
            storage->format_name,
            storage->compression_method,
            storage_snapshot->metadata->getColumns(),
            format_filter_info->column_mapper.get(),
            storage->format_settings ? &*storage->format_settings : nullptr);

    const bool count_in_one_chunk = need_only_count && readsOnlyRowCount(query_info, info);

    /// Held until the sources are constructed, see `trySplitSingleFile`.
    RWLockImpl::LockHolder split_file_read_lock;
    auto split_file = trySplitSingleFile(format_filter_info, query_condition_cache_table_id, split_file_read_lock);
    if (split_file)
        num_streams = std::min(split_file->buckets.size(), max_num_streams);

    /// The buckets of a split file have its footer, so the total is known before reading. Not with a filter, which may prune
    /// some of their row groups once they are opened.
    std::optional<size_t> split_file_rows;
    if (split_file && !format_filter_info->hasFilter())
        split_file_rows = getNumRowsOfBuckets(split_file->buckets);

    /// Otherwise, only if the files to read are known before reading, see `RowsToReadTotal`. Not if broken files are
    /// skipped: the rest of a file that breaks after it was counted is not read, and the total can't be lowered.
    RowsToReadTotalPtr rows_to_read_total;
    if (!split_file_rows && !skip_failed_data_files && !storage->use_table_fd && storage->format_name != "Distributed")
    {
        if (split_file)
            rows_to_read_total = std::make_shared<RowsToReadTotal>(split_file->buckets.size(), getQueryInfo().trivial_limit);
        else if (auto files = files_iterator->tryGetFiles(); files && !files->empty())
            rows_to_read_total = std::make_shared<RowsToReadTotal>(files->size(), getQueryInfo().trivial_limit);
    }

    Pipes pipes;
    pipes.reserve(num_streams);

    auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(ctx->getSettingsRef(), num_streams);
    /// If the sources of a split file get no more than one parsing thread each, let them parse in the
    /// threads of the pipeline instead. It saves starting a thread pool as large as the pipeline (which
    /// is noticeable for short queries), and passing every task of the readers between the threads.
    if (split_file && num_streams >= parser_shared_resources->max_parsing_threads)
        parser_shared_resources = FormatParserSharedResources::singleThreaded(ctx->getSettingsRef(), num_streams);

    for (size_t i = 0; i < num_streams; ++i)
    {
        /// In case of reading from fd we have to check whether we have already created
        /// the read buffer from it in Storage constructor (for schema inference) or not.
        /// If yes, then we should use it in StorageFileSource. Atomic bool flag is needed
        /// to prevent data race in case of parallel reads.
        std::unique_ptr<ReadBuffer> read_buffer;
        if (storage->has_peekable_read_buffer_from_fd.exchange(false))
            read_buffer = std::move(storage->peekable_read_buffer_from_fd);

        auto source = std::make_shared<StorageFileSource>(
            info,
            storage,
            ctx,
            max_block_size,
            files_iterator,
            std::move(read_buffer),
            need_only_count,
            count_in_one_chunk,
            parser_shared_resources,
            format_filter_info,
            lazy_row_index_registry,
            top_k_query_condition_cache_key,
            query_condition_cache_table_id,
            split_file,
            rows_to_read_total);

        if (i == 0 && split_file_rows)
        {
            const UInt64 limit = getQueryInfo().trivial_limit;
            source->addTotalRowsApprox(limit ? std::min<UInt64>(*split_file_rows, limit) : *split_file_rows);
        }

        pipes.emplace_back(std::move(source));
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));
    size_t output_ports = pipe.numOutputPorts();
    const bool parallelize_output = ctx->getSettingsRef()[Setting::parallelize_output_from_storages];
    /// `max_num_streams` is a read-parallelism request, not a thread budget.
    size_t resize_to = std::min(max_num_streams, build_settings.max_threads);
    /// A read that only counts rows passes on chunks without values (see `readsOnlyRowCount`): more streams would only start threads.
    if (count_in_one_chunk)
        resize_to = std::min(resize_to, output_ports);
    if (parallelize_output && storage->parallelizeOutputAfterReading(ctx) && output_ports > 0 && output_ports < resize_to)
        pipe.resize(resize_to);
    /// The sources of a split file read whole buckets, and the rows passing a filter may all be in one of them.
    else if (parallelize_output && storage->parallelizeOutputAfterReading(ctx) && split_file && output_ports > 1)
    {
        /// The setting's default (24) splits only from 48 streams, but one `Resize` over 16 or 32 streams already slows short queries.
        static constexpr UInt64 split_file_min_streams_per_resize = 8;
        pipe.resize(
            resize_to,
            /*strict=*/ false,
            std::min<UInt64>(build_settings.min_outstreams_per_resize_after_split, split_file_min_streams_per_resize));
    }
    else if (parallelize_output && storage->parallelizeOutputAfterReading(ctx))
        resizeOutputAfterReading(pipe, resize_to, /* keep_streams = */ need_only_count, build_settings.min_outstreams_per_resize_after_split);

    if (pipe.empty())
        pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(info.source_header)));

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

/// Reads only the specified rows of the specified files, for the lazy branch of lazy
/// materialization (see LazilyReadFromFile). Single stream: files in the given (registration)
/// order, rows within a file in ascending order (guaranteed by `parquet.preserve_order`).
class StorageFileLazyRowsSource final : public ISource, WithContext
{
public:
    StorageFileLazyRowsSource(
        SharedHeader header,
        std::shared_ptr<StorageFile> storage_,
        ReadFromFormatInfo info_,
        const ContextPtr & context_,
        size_t max_block_size_,
        VectorWithMemoryTracking<FileLazyMaterializingRows::FileRows> files_)
        : ISource(std::move(header), false)
        , WithContext(context_)
        , storage(std::move(storage_))
        , info(std::move(info_))
        , max_block_size(max_block_size_)
        , files(std::move(files_))
    {
        read_lock = storage->lockRwlock(RWLockImpl::Read, getContext());
        parser_shared_resources = std::make_shared<FormatParserSharedResources>(getContext()->getSettingsRef(), /*num_streams_=*/ 1);
    }

    String getName() const override { return "StorageFileLazyRows"; }

    void cancel(CancelReason reason) noexcept override
    {
        /// A partial result must still get the deferred columns of the rows already selected by the main branch.
        if (reason == CancelReason::PartialResult)
            return;

        ISource::cancel(reason);
    }
    using ISource::cancel;

    Chunk generate() override
    {
        while (true)
        {
            if (!reader)
            {
                if (next_file_index >= files.size())
                    return {};

                const auto & file = files[next_file_index];
                ++next_file_index;
                const auto & path = file.file.path;

                /// The row numbers to read were produced by the main pass of the query from a
                /// concrete generation of the file. Reading the deferred columns from a different
                /// generation (the file was rewritten between the two passes) would silently
                /// combine rows of two versions of the file, so fail close instead.
                /// A rewrite that replaces the file (a rename, the common atomic-update pattern)
                /// changes the inode; an in-place rewrite changes the sub-second mtime unless it
                /// lands within the same filesystem timestamp tick as the write the main pass saw
                /// and keeps the byte size - the same residual window every single-pass read of a
                /// concurrently rewritten local file has. (getFileStat throws if the file is gone.)
                auto file_stat = getFileStat(path, /*use_table_fd=*/ false, -1, storage->getName());
                /// The token is built from `platformFileVersion`, not from this `stat`: the CRT's
                /// `stat` has whole-second precision and no inode on Windows, which would collapse
                /// exactly the same-size in-place rewrite the token exists to distinguish.
                bool version_token_still_holds = fileCacheVersionTokenStillHolds(path, file.file.version_token);
                /// Armed, this stands in for a replacement of the file.
                fiu_do_on(FailPoints::file_read_inject_version_token_mismatch, { version_token_still_holds = false; });
                if (!version_token_still_holds)
                    throwFileChanged(path);

                read_buf = createReadBuffer(path, file_stat, /*use_table_fd=*/ false, -1, storage->compression_method, getContext());

                /// `createReadBuffer` opens the file by path, strictly after the `stat` above;
                /// check the opened file to close that window the same way the main pass does.
                if (!fileCacheVersionTokenHoldsForReadBuffer(*read_buf, path, file.file.version_token))
                    throwFileChanged(path);

                /// Exactly the synthetic metadata the main pass builds - unconditionally, under the
                /// same rules - so both passes read this file under one and the same format metadata
                /// cache contract (e.g. the Parquet footer cache, keyed by path and this token).
                /// Symmetry is what matters here: whatever footer the main pass interpreted the file
                /// with when it picked the row numbers, this pass gets the very same one, so the two
                /// passes cannot end up on different interpretations of the file. How strong the token
                /// itself is (sub-second mtime + inode + size) is a property of every local `Parquet`
                /// read, single-pass ones included, not something lazy materialization changes.
                std::optional<RelativePathWithMetadata> object_with_metadata;
                {
                    ObjectMetadata md;
                    md.size_bytes = file_stat.st_size;
                    md.last_modified = Poco::Timestamp::fromEpochTime(file_stat.st_mtime);
                    md.etag = file.file.version_token;
                    md.etag_is_strong = isFileCacheVersionTokenSettled(static_cast<Int64>(file_stat.st_mtime));
                    object_with_metadata.emplace(path, std::move(md));
                    object_with_metadata->path_for_content_cache = path;
                    object_with_metadata->credentials_identity_for_content_cache = String{};
                    object_with_metadata->read_pinned_to_etag = true;
                    if (auto table_uuid = getColumnsCacheTableUUIDOfExternalFile(storage->getStorageID()))
                    {
                        object_with_metadata->storage_type_for_content_cache = ObjectStorageType::Local;
                        object_with_metadata->table_uuid_for_content_cache = *table_uuid;
                    }
                }

                /// The rows of a file must be returned in ascending order, otherwise
                /// LazyMaterializingTransform would restore the original row order incorrectly.
                FormatSettings format_settings = storage->format_settings ? *storage->format_settings : getFormatSettings(getContext());
                format_settings.parquet.preserve_order = true;
                format_settings.vortex.preserve_order = true;

                /// There is no filter and no prewhere here: the surviving rows are known exactly,
                /// so the deferred columns are read without any filtering expressions.
                auto format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, getContext(), nullptr, nullptr, nullptr);
                format_filter_info->rows_to_read = file.rows;
                format_filter_info->need_row_numbers = true;

                if (object_with_metadata)
                {
                    input_format = FormatFactory::instance().getInputWithMetadata(
                        storage->format_name,
                        *read_buf,
                        info.format_header,
                        getContext(),
                        max_block_size,
                        object_with_metadata,
                        format_settings,
                        parser_shared_resources,
                        format_filter_info,
                        /*is_remote_fs=*/ false,
                        CompressionMethod::None,
                        /*need_only_count=*/ false);
                }
                else
                {
                    input_format = FormatFactory::instance().getInput(
                        storage->format_name,
                        *read_buf,
                        info.format_header,
                        getContext(),
                        max_block_size,
                        format_settings,
                        parser_shared_resources,
                        format_filter_info,
                        /*is_remote_fs=*/ false,
                        CompressionMethod::None,
                        /*need_only_count=*/ false);
                }
                input_format->setSerializationHints(info.serialization_hints);
                input_format->setMapColumnsReadByOneSide(info.map_columns_read_by_keys, info.map_columns_read_by_values);

                QueryPipelineBuilder builder;
                builder.init(Pipe(input_format));

                if (info.columns_description.hasDefaults())
                {
                    builder.addSimpleTransform([&](const SharedHeader & block_header)
                    {
                        return std::make_shared<AddingDefaultsTransform>(block_header, info.columns_description, *input_format, getContext());
                    });
                }

                builder.addSimpleTransform([&](const SharedHeader & block_header)
                {
                    return std::make_shared<ExtractColumnsTransform>(block_header, info.requested_columns);
                });

                pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
                pipeline->disableProfileEventUpdate();
                reader = std::make_unique<PullingPipelineExecutor>(*pipeline);

                ProfileEvents::increment(ProfileEvents::EngineFileLikeReadFiles);
            }

            Chunk chunk;
            if (reader->pull(chunk))
            {
                size_t chunk_size = input_format->getApproxBytesReadForChunk();
                progress(chunk.getNumRows(), chunk_size ? chunk_size : chunk.bytes());
                return chunk;
            }

            reader.reset();
            pipeline = nullptr;
            input_format.reset();
            read_buf.reset();
        }
    }

    void onFinish() override { parser_shared_resources->finishStream(); }

private:
    [[noreturn]] static void throwFileChanged(const String & path)
    {
        throw Exception(ErrorCodes::FILE_CHANGED_DURING_READ,
            "Lazy materialization: file {} was modified between the main reading pass and the lazy reading pass. "
            "Rerun the query, or disable the query_plan_optimize_lazy_materialization_for_file setting",
            path);
    }

    std::shared_ptr<StorageFile> storage;
    ReadFromFormatInfo info;
    size_t max_block_size;
    VectorWithMemoryTracking<FileLazyMaterializingRows::FileRows> files;
    size_t next_file_index = 0;

    FormatParserSharedResourcesPtr parser_shared_resources;
    std::unique_ptr<ReadBuffer> read_buf;
    InputFormatPtr input_format;
    std::unique_ptr<QueryPipeline> pipeline;
    std::unique_ptr<PullingPipelineExecutor> reader;

    RWLockImpl::LockHolder read_lock;
};

std::shared_ptr<ISource> StorageFile::createLazyRowsSource(
    std::shared_ptr<StorageFile> storage,
    const ReadFromFormatInfo & info,
    const ContextPtr & context,
    size_t max_block_size,
    VectorWithMemoryTracking<FileLazyMaterializingRows::FileRows> files)
{
    return std::make_shared<StorageFileLazyRowsSource>(
        std::make_shared<const Block>(info.source_header), storage, info, context, max_block_size, std::move(files));
}


class StorageFileSink final : public SinkToStorage, WithContext
{
public:
    StorageFileSink(
        const StorageMetadataPtr & metadata_snapshot_,
        const String & table_name_for_log_,
        int table_fd_,
        bool use_table_fd_,
        std::string base_path_,
        std::string path_,
        const CompressionMethod compression_method_,
        const std::optional<FormatSettings> & format_settings_,
        const String & format_name_,
        const ContextPtr & context_,
        int flags_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock())), WithContext(context_)
        , metadata_snapshot(metadata_snapshot_)
        , table_name_for_log(table_name_for_log_)
        , table_fd(table_fd_)
        , use_table_fd(use_table_fd_)
        , base_path(std::move(base_path_))
        , path(std::move(path_))
        , compression_method(compression_method_)
        , format_name(format_name_)
        , format_settings(format_settings_)
        , flags(flags_)
    {
        initialize();
    }

    StorageFileSink(
        const StorageMetadataPtr & metadata_snapshot_,
        const String & table_name_for_log_,
        RWLockImpl::LockHolder && lock_,
        int table_fd_,
        bool use_table_fd_,
        std::string base_path_,
        const std::string & path_,
        const CompressionMethod compression_method_,
        const std::optional<FormatSettings> & format_settings_,
        const String & format_name_,
        const ContextPtr & context_,
        int flags_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock())), WithContext(context_)
        , metadata_snapshot(metadata_snapshot_)
        , table_name_for_log(table_name_for_log_)
        , table_fd(table_fd_)
        , use_table_fd(use_table_fd_)
        , base_path(std::move(base_path_))
        , path(path_)
        , compression_method(compression_method_)
        , format_name(format_name_)
        , format_settings(format_settings_)
        , flags(flags_)
        , lock(std::move(lock_))
    {
        if (!lock)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");
        initialize();
    }

    ~StorageFileSink() override
    {
        if (isCancelled())
            cancelBuffers();
    }

    void initialize()
    {
        std::unique_ptr<WriteBufferFromFileDescriptor> naked_buffer;
        if (use_table_fd)
        {
            naked_buffer = std::make_unique<WriteBufferFromFileDescriptor>(table_fd, DBMS_DEFAULT_BUFFER_SIZE);
        }
        else
        {
            flags |= O_WRONLY | O_APPEND | O_CREAT;
            naked_buffer = std::make_unique<WriteBufferFromFile>(path, DBMS_DEFAULT_BUFFER_SIZE, flags);
        }

        /// In case of formats with prefixes if file is not empty we have already written prefix.
        bool do_not_write_prefix = naked_buffer->size();
        const auto & settings = getContext()->getSettingsRef();

        /// The size is re-checked here, per sink: `StorageFile::write` checks it once at query
        /// start, and not at all when writing through a file descriptor or a partitioned path.
        if (do_not_write_prefix
            && !FormatFactory::instance().checkIfFormatSupportAppend(format_name, getContext(), format_settings))
            throw Exception(
                ErrorCodes::CANNOT_APPEND_TO_FILE,
                "Data cannot be appended to {} because the {} format doesn't support appends",
                use_table_fd ? "the given file descriptor" : ("file " + path), format_name);
        write_buf = wrapWriteBufferWithCompressionMethod(
            std::move(naked_buffer),
            compression_method,
            static_cast<int>(settings[Setting::output_format_compression_level]),
            static_cast<int>(settings[Setting::output_format_compression_zstd_window_log]),
            settings[Setting::snappy_mode],
            DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
            settings[Setting::max_generic_compression_threads]);

        writer = FormatFactory::instance().getOutputFormatParallelIfPossible(format_name,
                                                                             *write_buf, metadata_snapshot->getSampleBlock(), getContext(), format_settings);

        if (do_not_write_prefix)
            writer->doNotWritePrefix();
    }

    String getName() const override { return "StorageFileSink"; }

    void consume(Chunk & chunk) override
    {
        if (isCancelled())
            return;
        writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
    }

    void onFinish() override
    {
        if (isCancelled())
            return;

        finalizeBuffers();
        releaseBuffers();
    }

    void onPipelineFinished() override
    {
        /// A `timeout_overflow_mode = 'break'` stop cancels the sink before `onFinish` but is a successful exit.
        if (isCancelled() && stage != Stage::Exception)
        {
            finalizeBuffers();
            releaseBuffers();
        }
    }

private:
    void finalizeBuffers()
    {
        if (!writer)
            return;

        try
        {
            writer->flush();
            writer->finalize();
            write_buf->finalize();
        }
        catch (...)
        {
            /// Stop ParallelFormattingOutputFormat correctly.
            cancelBuffers();
            throw;
        }
    }

    void releaseBuffers()
    {
        writer.reset();
        write_buf.reset();
    }

    void cancelBuffers() noexcept
    {
        if (writer)
            writer->cancel();
        if (write_buf)
            write_buf->cancel();
    }

    StorageMetadataPtr metadata_snapshot;
    String table_name_for_log;

    std::unique_ptr<WriteBuffer> write_buf;
    OutputFormatPtr writer;

    int table_fd;
    bool use_table_fd;
    std::string base_path;
    std::string path;
    CompressionMethod compression_method;
    std::string format_name;
    std::optional<FormatSettings> format_settings;

    int flags;
    RWLockImpl::LockHolder lock;
};

class PartitionedStorageFileSink : public PartitionedSink
{
public:
    PartitionedStorageFileSink(
        std::shared_ptr<IPartitionStrategy> partition_strategy_,
        const StorageMetadataPtr & metadata_snapshot_,
        const String & table_name_for_log_,
        RWLockImpl::LockHolder && lock_,
        String base_path_,
        String path_,
        const CompressionMethod compression_method_,
        const std::optional<FormatSettings> & format_settings_,
        const String & format_name_,
        ContextPtr context_,
        int flags_)
        : PartitionedSink(partition_strategy_, context_, std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , path(std::move(path_))
        , metadata_snapshot(metadata_snapshot_)
        , table_name_for_log(table_name_for_log_)
        , base_path(std::move(base_path_))
        , compression_method(compression_method_)
        , format_name(format_name_)
        , format_settings(format_settings_)
        , context(context_)
        , flags(flags_)
        , lock(std::move(lock_))
    {
    }

    SinkPtr createSinkForPartition(const String & partition_id) override
    {
        std::string filepath = partition_strategy->getPathForWrite(path, partition_id);

        /// A partition id is data-derived and may contain `..`, so both checks have to precede the
        /// first filesystem side effect.
        validatePartitionKey(filepath, true);
        checkCreationIsAllowedResolvingDotDot(context, context->getUserFilesPath(), filepath, /*can_be_directory=*/ true);

        fs::create_directories(pathFromString(filepath).parent_path());
        return std::make_shared<StorageFileSink>(
            metadata_snapshot,
            table_name_for_log,
            -1,
            /* use_table_fd */false,
            base_path,
            filepath,
            compression_method,
            format_settings,
            format_name,
            context,
            flags);
    }

    void onPipelineFinished() override
    {
        if (isCancelled() && stage != Stage::Exception)
            PartitionedSink::onFinish();
    }

private:
    const String path;
    StorageMetadataPtr metadata_snapshot;
    String table_name_for_log;

    std::string base_path;
    CompressionMethod compression_method;
    std::string format_name;
    std::optional<FormatSettings> format_settings;

    ContextPtr context;
    int flags;
    RWLockImpl::LockHolder lock;
};


void StorageFile::throwIfReadOnly() const
{
    if (read_only)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Table '{}' is in readonly mode", getStorageID().getNameForLogs());
}

void StorageFile::checkInsertIsAllowed(ContextPtr) const
{
    throwIfReadOnly();
}

SinkToStoragePtr StorageFile::write(
    const ASTPtr & query,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    bool /*async_insert*/)
{
    throwIfReadOnly();

    if (!use_table_fd && archive_info.has_value())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Writing to archives is not supported");

    if (format_name == "Distributed")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method write is not implemented for Distributed format");

    int flags = 0;

    if (context->getSettingsRef()[Setting::engine_file_truncate_on_insert])
        flags |= O_TRUNC;

    bool has_wildcards = path_for_partitioned_write.contains(PartitionedSink::PARTITION_ID_WILDCARD);
    const auto * insert_query = dynamic_cast<const ASTInsertQuery *>(query.get());
    bool is_partitioned_implementation = insert_query && insert_query->partition_by && has_wildcards;

    if (is_partitioned_implementation)
    {
        if (path_for_partitioned_write.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty path for partitioned write");

        auto partition_strategy = PartitionStrategyFactory::get(
            PartitionStrategyFactory::StrategyType::WILDCARD,
            insert_query->partition_by,
            metadata_snapshot->getColumns().getAll(),
            context,
            format_name,
            is_path_with_globs,
            has_wildcards,
            /* partition_columns_in_data_file */true);

        return std::make_shared<PartitionedStorageFileSink>(
            partition_strategy,
            metadata_snapshot,
            getStorageID().getNameForLogs(),
            lockRwlock(RWLockImpl::Write, context),
            base_path,
            path_for_partitioned_write,
            chooseCompressionMethod(path_for_partitioned_write, compression_method),
            format_settings,
            format_name,
            context,
            flags);
    }

    auto lock = lockRwlock(RWLockImpl::Write, context);

    String path;
    std::optional<String> path_to_publish;
    if (!paths.empty())
    {
        if (is_path_with_globs)
            throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED,
                            "Table '{}' is in readonly mode because of globs in filepath",
                            getStorageID().getNameForLogs());

        path = paths.front();
        fs::create_directories(pathFromString(path).parent_path());

        std::error_code error_code;
        if (!context->getSettingsRef()[Setting::engine_file_truncate_on_insert] && !is_path_with_globs
            && !FormatFactory::instance().checkIfFormatSupportAppend(format_name, context, format_settings)
            && fs::file_size(pathFromString(path), error_code) != 0 && !error_code)
        {
            if (context->getSettingsRef()[Setting::engine_file_allow_create_multiple_files])
            {
                auto pos = path.find_first_of('.', path.find_last_of('/'));
                size_t index = paths.size();
                String new_path;
                do
                {
                    new_path = path.substr(0, pos) + "." + std::to_string(index) + (pos == std::string::npos ? "" : path.substr(pos));
                    ++index;
                }
                while (fs::exists(pathFromString(new_path)));
                path = new_path;
                path_to_publish = std::move(new_path);
            }
            else
                throw Exception(
                    ErrorCodes::CANNOT_APPEND_TO_FILE,
                    "File {} already exists and data cannot be appended to this file as the {} format doesn't support appends."
                    " You can enable truncate on insertion with the `engine_file_truncate_on_insert` setting,"
                    " or you can configure ClickHouse to create a new file "
                    "on each insert by enabling the setting `engine_file_allow_create_multiple_files`",
                    path, format_name);
        }
    }

    auto sink = std::make_shared<StorageFileSink>(
        metadata_snapshot,
        getStorageID().getNameForLogs(),
        std::move(lock),
        table_fd,
        use_table_fd,
        base_path,
        path,
        chooseCompressionMethod(path, compression_method),
        format_settings,
        format_name,
        context,
        flags);

    /// A reader that cannot stat a path throws, so `paths` may only name the file once it exists.
    if (path_to_publish)
    {
        std::lock_guard paths_lock{paths_mutex};
        paths.push_back(std::move(*path_to_publish));
    }

    return sink;
}

bool StorageFile::storesDataOnDisk() const
{
    return is_db_table;
}

bool StorageFile::hasUnreplicatedTableDataOnDisk() const
{
    /// A table over a file descriptor owns nothing.
    if (use_table_fd)
        return false;

    /// Read-only variants over an explicit path are deliberately not recognized here, even though `write` rejects
    /// them, because whether a path denotes such a variant is not decided by the `CREATE TABLE` query alone, so
    /// the same query could be accepted on one replica and rejected on another:
    /// - an archive: the `::` path syntax is interpreted only when `allow_archive_path_syntax` is enabled, and a
    ///   `Replicated` database applies on other replicas only the settings changed by the initiating query, not
    ///   each replica's own profile, so the path can denote an archive on one replica and a plain file on another;
    /// - a glob: `is_path_with_globs` follows the number of files the pattern matches on the local filesystem
    ///   right now, so a table accepted as read-only could also later become writable.
    /// Rejecting such a read-only table is a false rejection, which this gate tolerates; accepting a table that
    /// turns out to own local unreplicated data is not.

    /// A table over an explicit path keeps its own data in a local file just like a table inside the database
    /// directory does, and that data is not replicated.
    return true;
}

Strings StorageFile::getPathsSnapshot() const
{
    std::lock_guard lock{paths_mutex};
    return paths;
}

Strings StorageFile::getDataPaths() const
{
    auto snapshot = getPathsSnapshot();
    if (snapshot.empty())
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Table '{}' is in readonly mode", getStorageID().getNameForLogs());
    return snapshot;
}

void StorageFile::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    if (!is_db_table)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED,
                        "Can't rename table {} bounded to user-defined file (or FD)", getStorageID().getNameForLogs());

    if (paths.size() != 1)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Can't rename table {} in readonly mode", getStorageID().getNameForLogs());

    std::string path_new = getTablePath(base_path + new_path_to_table_data, format_name);
    if (path_new == paths[0])
        return;

    fs::create_directories(pathFromString(path_new).parent_path());
    fs::rename(pathFromString(paths[0]), pathFromString(path_new));

    paths[0] = std::move(path_new);
    renameInMemory(new_table_id);
}

void StorageFile::truncate(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /* metadata_snapshot */,
    ContextPtr /* context */,
    TableExclusiveLockHolder &)
{
    throwIfReadOnly();

    if (is_path_with_globs)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Can't truncate table '{}' in readonly mode", getStorageID().getNameForLogs());

    if (use_table_fd)
    {
        if (0 != ::ftruncate(table_fd, 0))
            throw ErrnoException(ErrorCodes::CANNOT_TRUNCATE_FILE, "Cannot truncate file at fd {}", toString(table_fd));
    }
    else
    {
        for (const auto & path : paths)
        {
            if (!fs::exists(pathFromString(path)))
                continue;

            if (0 != platformTruncate(path, 0))
                ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, path, "Cannot truncate file at {}", path);
        }
    }
}

void StorageFile::addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const
{
    if (checkAndGetLiteralArgument<String>(evaluateConstantExpressionOrIdentifierAsLiteral(args[0], context), "format") == "auto")
        args[0] = make_intrusive<ASTLiteral>(format_name);
}

void registerStorageFile(StorageFactory & factory);
void registerStorageFile(StorageFactory & factory)
{
    StorageFactory::StorageFeatures storage_features{
        .supports_settings = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::FILE,
        .has_builtin_setting_fn = Settings::hasBuiltin,
        .stores_data_on_disk = true,
        .supports_temporary = true,
    };

    factory.registerStorage(
        "File",
        [](const StorageFactory::Arguments & factory_args)
        {
            checkStorageSettingNames(factory_args);

            auto context = factory_args.getLocalContext();
            StorageFile::CommonArguments storage_args
            {
                WithContext(context),
                factory_args.table_id,
                {},
                {},
                {},
                factory_args.columns,
                factory_args.constraints,
                factory_args.comment,
                {},
            };

            ASTs & engine_args_ast = factory_args.engine_args;

            if (!(engine_args_ast.size() >= 1 && engine_args_ast.size() <= 3)) // NOLINT
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                                "Storage File requires from 1 to 3 arguments: "
                                "name of used format, source and compression_method.");

            /// Only a table over a file descriptor does not own its data, see `StorageFile::hasUnreplicatedTableDataOnDisk`.
            /// Checked before the storage is constructed, because the construction resolves the path and may infer the schema
            /// from the file, which would turn a deterministic rejection into a file or schema error. This also covers
            /// `ENGINE = URL('file://...')`, which creates its delegate with this creator.
            bool is_table_over_fd = false;
            if (engine_args_ast.size() >= 2)
            {
                if (tryGetIdentifierName(engine_args_ast[1]))
                    is_table_over_fd = true;
                else if (const auto * literal = engine_args_ast[1]->as<ASTLiteral>())
                    is_table_over_fd = literal->value.getType() == Field::Types::Int64 || literal->value.getType() == Field::Types::UInt64;
            }
            if (!is_table_over_fd)
                throwIfUnreplicatedTableDataNotAllowed(factory_args);

            engine_args_ast[0] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args_ast[0], factory_args.getLocalContext());
            storage_args.format_name = checkAndGetLiteralArgument<String>(engine_args_ast[0], "format_name");

            // Use format settings from global server context + settings from
            // the SETTINGS clause of the create query. Settings from current
            // session and user are ignored.
            if (factory_args.storage_def->settings)
            {
                Settings settings = factory_args.getContext()->getSettingsCopy();

                // Applying the changes validates the values, not the names.
                settings.applyChanges(factory_args.storage_def->settings->changes);

                storage_args.format_settings = getFormatSettings(factory_args.getContext(), settings);
            }
            else
            {
                storage_args.format_settings = getFormatSettings(factory_args.getContext());
            }

            if (engine_args_ast.size() == 1) /// Table in database
                return std::make_shared<StorageFile>(factory_args.relative_data_path, storage_args);

            /// Will use FD if engine_args[1] is int literal or identifier with std* name
            int source_fd = -1;
            std::optional<StorageFile::FileSource> file_source;

            if (auto opt_name = tryGetIdentifierName(engine_args_ast[1]))
            {
                if (*opt_name == "stdin")
                    source_fd = STDIN_FILENO;
                else if (*opt_name == "stdout")
                    source_fd = STDOUT_FILENO;
                else if (*opt_name == "stderr")
                    source_fd = STDERR_FILENO;
                else
                    throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier '{}' in second arg of File storage constructor",
                        *opt_name);
            }
            else if (const auto * literal = engine_args_ast[1]->as<ASTLiteral>())
            {
                auto type = literal->value.getType();
                /// A numeric descriptor comes from outside of the process (e.g. a redirection of the shell): it is a kernel one.
                if (type == Field::Types::Int64)
                    source_fd = fromKernelFileDescriptor(static_cast<int>(literal->value.safeGet<Int64>()));
                else if (type == Field::Types::UInt64)
                    source_fd = fromKernelFileDescriptor(static_cast<int>(literal->value.safeGet<UInt64>()));
                else if (type == Field::Types::String)
                    file_source = StorageFile::FileSource::parse(literal->value.safeGet<String>(), factory_args.getLocalContext());
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second argument must be path or file descriptor");
            }

            if (engine_args_ast.size() == 3)
            {
                engine_args_ast[2] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args_ast[2], factory_args.getLocalContext());
                storage_args.compression_method = checkAndGetLiteralArgument<String>(engine_args_ast[2], "compression_method");
            }
            else
                storage_args.compression_method = "auto";

            if (0 <= source_fd) /// File descriptor
                return std::make_shared<StorageFile>(source_fd, storage_args);

            if (!file_source)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second argument must be path or file descriptor");

            /// User's file
            return std::make_shared<StorageFile>(*file_source, storage_args);
        },
        SecretArgumentsSpec{},
        storage_features,
        Documentation{
            .description = R"DOCS_MD(
The File table engine keeps the data in a file in one of the supported [file formats](/reference/formats/index#formats-overview) (`TabSeparated`, `Native`, etc.).

Usage scenarios:

- Data export from ClickHouse to file.
- Convert data from one format to another.
- Updating data in ClickHouse via editing a file on a disk.

<Note>
This engine is not currently available in ClickHouse Cloud, please [use the S3 table function instead](/reference/functions/table-functions/s3).
</Note>

## Usage in ClickHouse Server {#usage-in-clickhouse-server}

```sql
File(Format)
```

The `Format` parameter specifies one of the available file formats. To perform
`SELECT` queries, the format must be supported for input, and to perform
`INSERT` queries – for output. The available formats are listed in the
[Formats](/reference/formats/index#formats-overview) section.

ClickHouse does not allow specifying filesystem path for `File`. It will use folder defined by [path](/reference/settings/server-settings/settings/other#path) setting in server configuration.

When creating table using `File(Format)` it creates empty subdirectory in that folder. When data is written to that table, it's put into `data.Format` file in that subdirectory.

You may manually create this subfolder and file in server filesystem and then [ATTACH](/reference/statements/attach) it to table information with matching name, so you can query data from that file.

<Note>
Be careful with this functionality, because ClickHouse does not keep track of external changes to such files. The result of simultaneous writes via ClickHouse and outside of ClickHouse is undefined.
</Note>

## Example {#example}

**1.** Set up the `file_engine_table` table:

```sql
CREATE TABLE file_engine_table (name String, value UInt32) ENGINE=File(TabSeparated)
```

By default ClickHouse will create folder `/var/lib/clickhouse/data/default/file_engine_table`.

**2.** Manually create `/var/lib/clickhouse/data/default/file_engine_table/data.TabSeparated` containing:

```bash
$ cat data.TabSeparated
one 1
two 2
```

**3.** Query the data:

```sql
SELECT * FROM file_engine_table
```

```text
┌─name─┬─value─┐
│ one  │     1 │
│ two  │     2 │
└──────┴───────┘
```

## Usage in ClickHouse-local {#usage-in-clickhouse-local}

In [clickhouse-local](/concepts/features/tools-and-utilities/clickhouse-local) File engine accepts file path in addition to `Format`. Default input/output streams can be specified using numeric or human-readable names like `0` or `stdin`, `1` or `stdout`. It is possible to read and write compressed files based on an additional engine parameter or file extension. The supported values are `none` (no compression), `gzip/gz`, `deflate`, `brotli/br`, `lzma/xz`, `zstd/zst`, `lz4`, `bz2`, and `snappy`. For `snappy`, the wire format is selected by the [snappy_mode](/reference/settings/session-settings/other#snappy_mode) setting (`basic` by default).

**Example:**

```bash
$ echo -e "1,2\n3,4" | clickhouse-local -q "CREATE TABLE table (a Int64, b Int64) ENGINE = File(CSV, stdin); SELECT a, b FROM table; DROP TABLE table"
```

## Details of Implementation {#details-of-implementation}

- Multiple `SELECT` queries can be performed concurrently, but `INSERT` queries will wait each other.
- Supported creating new file by `INSERT` query.
- If file exists, `INSERT` would append new values in it, but only for formats that support appending. Formats that do not support it, such as `Avro`, `Arrow`, `JSON`, `Npy`, `ORC` and `Parquet`, reject an `INSERT` into a non-empty file with `CANNOT_APPEND_TO_FILE`. For a plain file path, use the `engine_file_truncate_on_insert` or `engine_file_allow_create_multiple_files` settings listed below instead; neither applies when writing through a file descriptor, where the caller owns the descriptor.
- Not supported:
  - `ALTER`
  - `SELECT ... SAMPLE`
  - Indices
  - Replication

## PARTITION BY {#partition-by}

`CREATE TABLE ... ENGINE = File` does not support `PARTITION BY`. To write separate files by a partition key, use `INSERT INTO FUNCTION file(...) PARTITION BY` with `{_partition_id}` in the file name. For example, `INSERT INTO FUNCTION file('out_{_partition_id}.csv', 'CSV', 'd Date, v String') PARTITION BY toYYYYMM(d) SELECT ...` writes one file per month, such as `out_202601.csv`. The placeholder is not expanded when reading, so read the files back with a glob, such as `file('out_*.csv')`.

To read data stored in Hive-style `key=value/` directories, use the [`file`](/reference/functions/table-functions/file#hive-style-partitioning) table function with `use_hive_partitioning = 1`. A filter on a partition column then reads only the matching files.

## Virtual columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.

## Settings {#settings}

- [engine_file_empty_if_not_exists](/reference/settings/session-settings/engine-file#engine_file_empty_if_not_exists) - allows to select empty data from a file that doesn't exist. Disabled by default.
- [engine_file_truncate_on_insert](/reference/settings/session-settings/engine-file#engine_file_truncate_on_insert) - allows to truncate file before insert into it. Disabled by default.
- [engine_file_allow_create_multiple_files](/reference/settings/session-settings/engine-file#engine_file_allow_create_multiple_files) - allows to create a new file on each insert if format has suffix. Disabled by default.
- [engine_file_skip_empty_files](/reference/settings/session-settings/engine-file#engine_file_skip_empty_files) - allows to skip empty files while reading. Disabled by default.
- [engine_file_skip_failed_data_files](/reference/settings/session-settings/engine-file#engine_file_skip_failed_data_files) - allows to skip files that fail to open or read (e.g. corrupted gzip files) while reading. Disabled by default.
- [storage_file_read_method](/reference/settings/session-settings/storage#storage_file_read_method) - method of reading data from storage file, one of: `read`, `pread`, `mmap`. The mmap method does not apply to clickhouse-server (it's intended for clickhouse-local). Default value: `pread` for clickhouse-server, `mmap` for clickhouse-local.
)DOCS_MD",
            .syntax = "ENGINE = File(format[, path | fd])",
            .related = {"URL"}});
}

SchemaCache & StorageFile::getSchemaCache(const ContextPtr & context)
{
    static SchemaCache schema_cache(context->getConfigRefSlow().getUInt("schema_inference_cache_max_elements_for_file", DEFAULT_SCHEMA_CACHE_ELEMENTS));
    return schema_cache;
}

}
