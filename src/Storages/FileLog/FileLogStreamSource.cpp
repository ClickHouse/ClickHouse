#include <Storages/FileLog/FileLogStreamSource.h>

#include <Columns/IColumn.h>
#include <Core/Streaming/CursorTree.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/FileLog/FileLogSettings.h>
#include <Storages/FileLog/StorageFileLog.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/ErrnoException.h>
#include <Common/Hex.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <thread>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_STAT;
extern const int CANNOT_FSTAT;
extern const int CANNOT_OPEN_FILE;
extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
}

namespace
{

/// The same as `configureContext` in `StorageFileLog.cpp`: the format settings of the table apply to the parser,
/// and the header detection is disabled.
ContextPtr makeFormatContext(const ContextPtr & context, const FileLogSettings & filelog_settings)
{
    auto format_context = Context::createCopy(context);
    format_context->applySettingsChanges(filelog_settings.getFormatSettings());
    format_context->setSetting("input_format_csv_detect_header", false);
    format_context->setSetting("input_format_tsv_detect_header", false);
    format_context->setSetting("input_format_custom_detect_header", false);
    return format_context;
}

/// The cursor tree splits its keys by dots, so a file name is a single key, where `.` is written as `%2E` and `%` as `%25`.
String encodeFileName(const String & file_name)
{
    String result;
    result.reserve(file_name.size());
    for (char c : file_name)
    {
        if (c == '.')
            result += "%2E";
        else if (c == '%')
            result += "%25";
        else
            result += c;
    }
    return result;
}

String decodeFileName(const String & key)
{
    String result;
    result.reserve(key.size());
    for (size_t i = 0; i < key.size(); ++i)
    {
        if (key[i] != '%')
        {
            result += key[i];
            continue;
        }
        if (i + 2 >= key.size() || !isHexDigit(key[i + 1]) || !isHexDigit(key[i + 2]))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid escape sequence in the file name '{}' in the cursor: a dot is written as %2E and a percent sign as %25", key);
        result += static_cast<char>(unhex2(&key[i + 1]));
        i += 2;
    }
    return result;
}

/// A record starts at the beginning of a file or after a newline.
bool isRecordStart(int fd, const String & file_name, UInt64 offset)
{
    if (offset == 0)
        return true;

    char c = 0;
    ssize_t res = 0;
    do
        res = ::pread(fd, &c, 1, static_cast<off_t>(offset - 1));
    while (res < 0 && errno == EINTR);
    if (res < 0)
        throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read file {} at offset {}", file_name, offset - 1);
    /// The file was truncated after its size was taken.
    if (res == 0)
        return false;
    return c == '\n';
}

/// The size of the beginning of a file that is kept as the evidence of its contents, see `FileState::head`.
constexpr size_t consumed_head_size = 256;

/// Reads the bytes [offset, offset + size) of the file, or less if the file ends earlier.
String readRange(int fd, const String & file_name, UInt64 offset, size_t size)
{
    String result(size, '\0');
    size_t bytes_read = 0;
    while (bytes_read < size)
    {
        ssize_t res = ::pread(fd, result.data() + bytes_read, size - bytes_read, static_cast<off_t>(offset + bytes_read));
        if (res < 0 && errno == EINTR)
            continue;
        if (res < 0)
            throw ErrnoException(
                ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read file {} at offset {}", file_name, offset + bytes_read);
        if (res == 0)
            break;
        bytes_read += static_cast<size_t>(res);
    }
    result.resize(bytes_read);
    return result;
}

/// The hash (`sipHash64`) of the bytes [offset, offset + size) of the file, or nothing if the file ends earlier.
/// The bytes are read in chunks of a fixed size: the range is given by a cursor, so its size is not limited by
/// the records that were read, and it must not be allocated as a whole.
std::optional<UInt64> hashRange(int fd, const String & file_name, UInt64 offset, size_t size)
{
    constexpr size_t chunk_size = 64 * 1024;
    SipHash hash;
    String chunk;
    size_t bytes_hashed = 0;
    while (bytes_hashed < size)
    {
        chunk = readRange(fd, file_name, offset + bytes_hashed, std::min(chunk_size, size - bytes_hashed));
        if (chunk.empty())
            return std::nullopt;
        hash.update(chunk.data(), chunk.size());
        bytes_hashed += chunk.size();
    }
    return hash.get64();
}

/// The offset of the last newline in the bytes [0, end) of the file, or nothing if there is none.
/// The bytes are read backward in chunks of a fixed size, so that a long record is not allocated as a whole.
std::optional<UInt64> findLastNewline(int fd, const String & file_name, UInt64 end)
{
    constexpr size_t chunk_size = 64 * 1024;
    while (end > 0)
    {
        const UInt64 begin = end > chunk_size ? end - chunk_size : 0;
        const String chunk = readRange(fd, file_name, begin, end - begin);
        /// The file was truncated after its size was taken.
        if (chunk.size() != end - begin)
            return std::nullopt;
        if (const size_t pos = chunk.rfind('\n'); pos != String::npos)
            return begin + pos;
        end = begin;
    }
    return std::nullopt;
}

struct stat statDescriptor(int fd, const String & file_name)
{
    struct stat file_stat{};
    if (fstat(fd, &file_stat) != 0)
        throw ErrnoException(ErrorCodes::CANNOT_FSTAT, "Cannot stat the opened file {}", file_name);
    return file_stat;
}

/// An entry of the cursor of the query.
struct CursorEntry
{
    /// The offset of the last read record. A file of the cursor of an incremental refresh has no offset
    /// if no record was read from it yet: it is read from the beginning.
    std::optional<Int64> offset;
    /// The cursor that a bounded read reports for an incremental refresh has the identity of the file (`inode`),
    /// the position after the last read record (`end`) and the evidence of the contents that were read (`fingerprint`):
    ///     {'<file name>': {'offset': ..., 'inode': ..., 'end': ..., 'fingerprint': ...}}.
    /// A file that does not match them was replaced or truncated since the cursor was taken and is read from the beginning.
    bool structured = false;
    std::optional<UInt64> inode;
    std::optional<UInt64> end;
    std::optional<Int64> fingerprint;
};

std::map<String, CursorEntry> parseCursor(const CursorTreeNodePtr & cursor)
{
    std::map<String, CursorEntry> result;
    if (!cursor)
        return result;

    for (const auto & [key, value] : *cursor)
    {
        const String file_name = decodeFileName(key);
        CursorEntry entry;
        if (const auto * offset = std::get_if<Int64>(&value))
        {
            entry.offset = *offset;
        }
        else
        {
            entry.structured = true;
            for (const auto & [field, field_value] : *std::get<CursorTreeNodePtr>(value))
            {
                const auto * number = std::get_if<Int64>(&field_value);
                if (number && field == "offset")
                    entry.offset = *number;
                else if (number && field == "inode")
                    entry.inode = static_cast<UInt64>(*number);
                else if (number && field == "end" && *number >= 0)
                    entry.end = static_cast<UInt64>(*number);
                else if (number && field == "fingerprint")
                    entry.fingerprint = *number;
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Unexpected key '{}' in the cursor for file '{}'. The cursor of a FileLog table is "
                        "{{'<file name>': <offset of the last read record>}}, where a dot in the file name is written as %2E",
                        field, file_name);
            }
            if (!entry.offset && !entry.inode)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The cursor for file '{}' has no offset", file_name);
        }
        result.emplace(file_name, entry);
    }
    return result;
}

}

FileLogStreamSource::FileLogStreamSource(
    StorageFileLog & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns,
    const StreamSettings & stream_settings_,
    size_t max_block_size_,
    size_t poll_timeout_ms_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns)))
    , storage(storage_)
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , format_context(makeFormatContext(context_, *storage_.getFileLogSettings()))
    , stream_settings(stream_settings_)
    , max_block_size(std::max<size_t>(1, max_block_size_))
    , poll_timeout_ms(poll_timeout_ms_)
    , handle_error_mode(storage.getStreamingHandleErrorMode())
    , log(storage.getLog())
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
    , pending_report(stream_settings.subscribe_for_updates ? nullptr : context->getStreamingCursor())
{
}

FileLogStreamSource::~FileLogStreamSource() = default;

FileLogStreamSource::FileDescriptor::~FileDescriptor()
{
    if (fd >= 0)
        [[maybe_unused]] int err = ::close(fd);
}

void FileLogStreamSource::updateFiles(bool initial)
{
    /// A name can be given to another file between the listing of the directory and the opening of the file
    /// (e.g. by log rotation). Then the directory is listed again, so that every file is read by its own state.
    while (!tryUpdateFiles(initial))
        LOG_DEBUG(log, "The files of the table were renamed while they were being listed, listing them again");
}

bool FileLogStreamSource::tryUpdateFiles(bool initial)
{
    const bool bounded = !stream_settings.subscribe_for_updates;

    /// The files of the directory by inode. A file with several names (hard links) is read once, under the first name
    /// that belongs to the table, if any.
    struct ListedFile
    {
        String name;
        /// The name matches the path of the table, so the file can be taken for reading. A file that is already read
        /// (or is in the cursor) is identified by its inode, so it is still read after it is renamed to a name that
        /// does not match (e.g. `app.log` -> `app.log.1` for the path `*.log`).
        bool admissible = false;
    };
    std::map<UInt64, ListedFile> listed_files;
    for (auto & [file_name, admissible] : storage.listStreamFiles())
    {
        const String file_path = storage.getFullDataPath(file_name);
        struct stat file_stat{};
        if (stat(file_path.c_str(), &file_stat) != 0)
        {
            /// The file was removed after listing the directory.
            if (errno == ENOENT)
                continue;
            throw ErrnoException(ErrorCodes::CANNOT_STAT, "Cannot stat file {}", file_path);
        }
        auto [it, inserted] = listed_files.try_emplace(static_cast<UInt64>(file_stat.st_ino), ListedFile{file_name, admissible});
        if (!inserted && !it->second.admissible && admissible)
            it->second = ListedFile{file_name, admissible};
    }

    for (auto & [inode, state] : files)
    {
        auto it = listed_files.find(inode);

        /// A file that left the directory is closed after its remaining records are read.
        state.removed = it == listed_files.end();
        if (state.removed)
            continue;

        if (state.name != it->second.name)
        {
            LOG_DEBUG(log, "File {} was renamed to {}, continuing to read it", state.name, it->second.name);
            state.name = it->second.name;
        }

        const UInt64 size = static_cast<UInt64>(statDescriptor(state.file->fd, state.name).st_size);
        if (size < state.position)
        {
            /// The file was truncated in place (e.g. by copytruncate): read it from the beginning.
            LOG_DEBUG(log, "File {} was truncated, reading it from the beginning", state.name);
            resetPosition(state);
        }
        else if (consumedContentsChanged(state))
        {
            /// The file was truncated and has grown again past the read position since the previous check.
            LOG_DEBUG(log, "File {} was truncated and written again, reading it from the beginning", state.name);
            resetPosition(state);
        }
    }

    /// A bounded stream reads only the files that exist at its start.
    if (bounded && !initial)
        return true;

    /// The cursor is read only at the start: a file that appears later is a new file.
    std::map<String, CursorEntry> cursor_entries;
    std::map<UInt64, const CursorEntry *> cursor_entries_by_inode;
    if (initial)
    {
        cursor_entries = parseCursor(stream_settings.cursor);
        for (const auto & [file_name, entry] : cursor_entries)
            if (entry.inode)
                cursor_entries_by_inode.emplace(*entry.inode, &entry);
    }

    const bool cursor_from_refresh = bounded && context->getStreamingCursor() != nullptr;

    bool consistent = true;
    for (const auto & [inode, listed_file] : listed_files)
    {
        if (files.contains(inode))
            continue;

        const String & file_name = listed_file.name;
        /// A file with a name that does not match the path of the table is read only if it is a file of the cursor
        /// renamed since the cursor was taken (log rotation), and only for the cursor of an incremental refresh, which
        /// was reported by a read of this table. The cursor of a query is given by the user, and an inode in it must not
        /// let the query read the other files of the directory.
        if (!listed_file.admissible && !(cursor_from_refresh && cursor_entries_by_inode.contains(inode)))
            continue;

        /// The state of a file is bound to an opened descriptor of the file with this inode: a file that gets
        /// the name later is not read in its place.
        const String file_path = storage.getFullDataPath(file_name);
        const int fd = ::open(file_path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
        if (fd < 0)
        {
            /// The file was removed after listing the directory.
            if (errno == ENOENT)
                continue;
            throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open file {}", file_path);
        }
        auto file = std::make_unique<FileDescriptor>(fd);

        const struct stat file_stat = statDescriptor(fd, file_name);
        if (static_cast<UInt64>(file_stat.st_ino) != inode || !S_ISREG(file_stat.st_mode))
        {
            consistent = false;
            continue;
        }
        const UInt64 size = static_cast<UInt64>(file_stat.st_size);

        FileState state;
        state.name = file_name;

        /// The entry of the cursor for the file: by name, or by inode for a file renamed since the cursor was taken
        /// (log rotation). An entry of the same name for another inode belongs to a file replaced by this one.
        const CursorEntry * entry = nullptr;
        if (auto it_entry = cursor_entries.find(file_name);
            it_entry != cursor_entries.end() && (!it_entry->second.inode || *it_entry->second.inode == inode))
            entry = &it_entry->second;
        else if (auto it_inode = cursor_entries_by_inode.find(inode); it_inode != cursor_entries_by_inode.end())
            entry = it_inode->second;
        else if (it_entry != cursor_entries.end())
            LOG_DEBUG(log, "File {} was replaced since the cursor, reading it from the beginning", file_name);

        if (entry && entry->structured)
        {
            /// The cursor of an incremental refresh: a file truncated since then is read from the beginning.
            /// A file may have grown again past the position of the cursor, so its contents are checked as well.
            if (!entry->offset)
            {
                /// No record was read from the file yet.
            }
            else if (*entry->offset >= 0 && entry->end && *entry->end > static_cast<UInt64>(*entry->offset) && *entry->end <= size
                && isRecordStart(fd, file_name, *entry->end))
            {
                const UInt64 record_offset = static_cast<UInt64>(*entry->offset);
                /// The last record read is right before the position, without its newline.
                const auto record_hash = hashRange(fd, file_name, record_offset, *entry->end - 1 - record_offset);
                if (record_hash)
                {
                    state.last_offset = *entry->offset;
                    state.position = *entry->end;
                    state.head = readRange(fd, file_name, 0, std::min<UInt64>(state.position, consumed_head_size));
                    state.last_record_hash = *record_hash;
                }
                else
                {
                    LOG_DEBUG(log, "File {} was truncated since the cursor, reading it from the beginning", file_name);
                }
            }
            else if (*entry->offset >= 0 && !entry->end && static_cast<UInt64>(*entry->offset) < size
                && isRecordStart(fd, file_name, static_cast<UInt64>(*entry->offset)))
            {
                state.last_offset = *entry->offset;
                state.position = *entry->offset;
                state.skip_record_at_position = true;
                state.head = readRange(fd, file_name, 0, std::min<UInt64>(state.position, consumed_head_size));
            }
            else
            {
                LOG_DEBUG(log, "File {} was truncated since the cursor, reading it from the beginning", file_name);
            }

            if (state.last_offset >= 0 && entry->fingerprint && *entry->fingerprint != fingerprint(state))
            {
                LOG_DEBUG(log, "File {} was truncated and written again since the cursor, reading it from the beginning", file_name);
                resetPosition(state);
            }
        }
        else if (entry)
        {
            const Int64 offset = *entry->offset;
            if (offset < 0 || static_cast<UInt64>(offset) >= size)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Offset {} in the cursor for file {} is outside the file of size {}", offset, file_name, size);
            if (!isRecordStart(fd, file_name, static_cast<UInt64>(offset)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Offset {} in the cursor for file {} is not the beginning of a record", offset, file_name);
            state.last_offset = offset;
            state.position = offset;
            state.skip_record_at_position = true;
            state.head = readRange(fd, file_name, 0, std::min<UInt64>(state.position, consumed_head_size));
        }

        else if (initial && stream_settings.tail)
        {
            /// `TAIL`: the complete records that exist at the start of the query are not read, as if the file had a cursor
            /// at its last complete record. An incomplete record at the end of the file is read when it is completed.
            if (const auto last_newline = findLastNewline(fd, file_name, size))
            {
                const auto previous_newline = findLastNewline(fd, file_name, *last_newline);
                const UInt64 record_offset = previous_newline ? *previous_newline + 1 : 0;
                const auto record_hash = hashRange(fd, file_name, record_offset, *last_newline - record_offset);
                if (record_hash)
                {
                    state.last_offset = static_cast<Int64>(record_offset);
                    state.position = *last_newline + 1;
                    state.head = readRange(fd, file_name, 0, std::min<UInt64>(state.position, consumed_head_size));
                    state.last_record_hash = *record_hash;
                }
            }
        }

        if (bounded)
            state.bound = size;

        state.file = std::move(file);
        files.emplace(inode, std::move(state));
    }

    return consistent;
}

void FileLogStreamSource::reportFinalCursor()
{
    /// Only an incremental refresh of a materialized view has the holder of the cursor.
    auto streaming_cursor = context->getStreamingCursor();
    if (!streaming_cursor)
        return;

    /// The cursor has the files that exist now, and it replaces the cursor of the previous refresh instead of being
    /// merged into it. So the cursor does not keep the previous name of a renamed file (a later refresh could take
    /// its obsolete position for the file by its inode), nor the position in a file that was truncated or replaced
    /// and has no complete records yet (a later refresh could take it for a valid position in the new contents).
    ///
    /// A file without a read position (nothing was read from it, or it was truncated) is still in the cursor, with
    /// its inode only: it is a file of the table, also after it is renamed to a name that does not match the path.
    auto cursor = std::make_shared<CursorTreeNode>();
    for (const auto & [inode, state] : files)
    {
        auto & entry = cursor->getSubtreeOrCreate(encodeFileName(state.name));
        entry->setValue("inode", static_cast<Int64>(inode));

        /// A file that was truncated and written again during the read is read from the beginning by the next read.
        if (state.last_offset < 0 || consumedContentsChanged(state))
            continue;

        entry->setValue("offset", state.last_offset);
        /// The record at the offset of the cursor was not read yet (it is incomplete): it is skipped by the next read.
        if (!state.skip_record_at_position)
            entry->setValue("end", static_cast<Int64>(state.position));
        entry->setValue("fingerprint", fingerprint(state));
    }
    streaming_cursor->replace(cursor);
    pending_report.finish();
}

void FileLogStreamSource::resetPosition(FileState & state)
{
    state.position = 0;
    state.last_offset = -1;
    state.skip_record_at_position = false;
    state.head.clear();
    state.last_record_hash.reset();
}

bool FileLogStreamSource::consumedContentsChanged(const FileState & state)
{
    return contentsChanged(state.file->fd, state.name, state.head, state.last_offset, state.position, state.last_record_hash);
}

bool FileLogStreamSource::contentsChanged(
    int fd, const String & file_name, const String & head, Int64 record_offset, UInt64 record_end, std::optional<UInt64> record_hash)
{
    if (!head.empty() && readRange(fd, file_name, 0, head.size()) != head)
        return true;

    if (record_hash)
    {
        /// The last record read is right before the read position, which is right after its newline. The newline is
        /// checked too: otherwise a rewrite that only extends the last record (e.g. `a` to `ab`) keeps its hash, while the
        /// read position falls inside the new record.
        chassert(record_offset >= 0 && record_end > static_cast<UInt64>(record_offset));
        if (!isRecordStart(fd, file_name, record_end))
            return true;
        const size_t record_size = record_end - 1 - static_cast<UInt64>(record_offset);
        if (hashRange(fd, file_name, static_cast<UInt64>(record_offset), record_size) != record_hash)
            return true;
    }

    return false;
}

Int64 FileLogStreamSource::fingerprint(const FileState & state)
{
    SipHash hash;
    hash.update(state.head.size());
    hash.update(state.head.data(), state.head.size());
    hash.update(state.last_record_hash.has_value());
    hash.update(state.last_record_hash.value_or(0));
    /// The values of the cursor are non-negative.
    return static_cast<Int64>(hash.get64() & 0x7FFFFFFFFFFFFFFFULL);
}

IProcessor::Status FileLogStreamSource::prepare()
{
    /// The query does not need the rest of the rows (e.g. a `DISTINCT` by constants or a `LIMIT BY` without keys
    /// already has its result), so it stopped the read. The bounded read of an incremental refresh still has to
    /// report the cursor after all the records of the bounded stream: these records are consumed by the query,
    /// although it does not need them, and the next refresh must not get them again. If the query was stopped
    /// by an exception or was cancelled instead, it fails, and the reported cursor is discarded along with it.
    if (getPort().isFinished() && !stream_finished && !isCancelled()
        && !stream_settings.subscribe_for_updates && context->getStreamingCursor())
    {
        if (!skip_remaining_records)
            LOG_DEBUG(log, "The query does not need more rows, skipping the remaining records to report the cursor");
        skip_remaining_records = true;
        return Status::Ready;
    }

    const auto status = ISource::prepare();
    if (status == Status::Finished)
        pending_report.finish();
    return status;
}

void FileLogStreamSource::onCancel() noexcept
{
    /// The query fails, so the cursor does not matter.
    pending_report.finish();
}

std::optional<Chunk> FileLogStreamSource::tryGenerate()
{
    /// An idle stream returns an empty chunk after a poll, so that the thread runs other processors in the meantime
    /// (e.g. the other tables of a `Merge` table) instead of waiting here.
    auto chunk = generate();
    if (!chunk && (stream_finished || isCancelled()))
        return std::nullopt;
    return chunk;
}

Chunk FileLogStreamSource::generate()
{
    if (stream_finished)
        return {};

    const bool bounded = !stream_settings.subscribe_for_updates;

    if (!started)
    {
        updateFiles(/* initial = */ true);
        started = true;
        poll_watch.restart();
    }
    else if (!bounded && poll_watch.elapsedMilliseconds() >= poll_timeout_ms)
    {
        /// Check the directory every `poll_timeout_ms`, even while there is a backlog of records to read.
        updateFiles(/* initial = */ false);
        poll_watch.restart();
    }

    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();

    EmptyReadBuffer empty_buf;
    auto parser_shared_resources = FormatParserSharedResources::singleThreaded(format_context->getSettingsRef());
    auto create_format = [&]
    {
        return FormatFactory::instance().getInput(
            storage.getFormatName(), empty_buf, non_virtual_header, format_context, max_block_size, std::nullopt, parser_shared_resources);
    };

    std::optional<String> exception_message;
    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e) -> size_t
    {
        if (handle_error_mode != StreamingHandleErrorMode::STREAM)
            throw std::move(e);

        exception_message = e.message();
        for (size_t i = 0; i < result_columns.size(); ++i)
        {
            result_columns[i]->rollback(*checkpoints[i]);
            /// The default of the data type, not of the column: zero may be not a value of an `Enum`.
            non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
        }
        return 1;
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    const Field table_name = storage.getStorageID().getTableName();
    size_t total_rows = 0;
    /// The rows of the files read in this pass. The rows of a file are taken from the executor after the contents
    /// read from it are verified.
    MutableColumns result_columns = non_virtual_header.cloneEmptyColumns();
    String line;
    /// The last record of the file that was read in this pass, for `FileState::last_record_hash`.
    String last_record;

    /// Start from the file after the one that filled the previous chunk, so that a file with a backlog does not starve the others.
    std::vector<UInt64> order;
    order.reserve(files.size());
    const auto start_it = files.lower_bound(next_inode);
    for (auto it = start_it; it != files.end(); ++it)
        order.push_back(it->first);
    for (auto it = files.begin(); it != start_it; ++it)
        order.push_back(it->first);

    std::vector<UInt64> drained_removed_files;
    /// A file whose records read in this pass were discarded, because it was rewritten while it was read: it has to be
    /// read again from the beginning, so the pass did not read everything, even if it returns no rows.
    bool has_file_to_read_again = false;
    for (const UInt64 inode : order)
    {
        if (isCancelled())
            break;

        auto & state = files.at(inode);
        const String & file_name = state.name;

        const UInt64 size = static_cast<UInt64>(statDescriptor(state.file->fd, file_name).st_size);

        /// A bounded stream does not check the directory again, so it handles a file truncated in place here: the rest of
        /// the contents that existed at the start of the query is lost, and the file is read from the beginning, up to
        /// the size at the start. An unbounded stream handles it at the next check of the directory.
        if (bounded && size < state.position)
        {
            LOG_DEBUG(log, "File {} was truncated, reading it from the beginning", file_name);
            resetPosition(state);
        }

        /// Nothing to read.
        if (size <= state.position || (state.bound && state.position >= *state.bound))
        {
            if (state.removed)
                drained_removed_files.push_back(inode);
            continue;
        }

        /// The file has new bytes, but it may have been rewritten since the last check of the directory (which is done
        /// only every `poll_timeout_ms`, and never again by a bounded stream): then the read position is not after a
        /// record of the new contents, and reading from it would return a part of a record and skip the records before it.
        /// Check the contents that were read before reading after them. For a bounded stream, the rest of the contents that
        /// existed at the start of the query is lost, so the new contents are read from the beginning, up to the size at
        /// the start, as for a truncated file.
        if (state.position > 0 && consumedContentsChanged(state))
        {
            LOG_DEBUG(log, "File {} was truncated and written again, reading it from the beginning", file_name);
            resetPosition(state);
        }

        /// The evidence of the contents read before this pass, to verify the contents read in it.
        const Int64 previous_last_offset = state.last_offset;
        const UInt64 previous_position = state.position;
        const std::optional<UInt64> previous_last_record_hash = state.last_record_hash;
        const size_t previous_total_rows = total_rows;

        /// Reads at the given position of the file, regardless of the position of the descriptor.
        ReadBufferFromFileDescriptorPRead reader(state.file->fd);
        reader.seek(static_cast<off_t>(state.position), SEEK_SET);

        bool reached_end = false;
        bool has_last_record = false;
        while (skip_remaining_records || total_rows < max_block_size)
        {
            /// Check the cancellation for every record: skipping the remaining records does not stop at `max_block_size`,
            /// and records that produce no rows (such as empty lines) do not count towards it.
            /// A cancelled query fails, so the cursor is not reported.
            if (isCancelled())
                break;

            const UInt64 offset = state.position;
            if (state.bound && offset >= *state.bound)
            {
                reached_end = true;
                break;
            }

            line.clear();
            readStringUntilNewlineInto(line, reader);

            /// A last line without a newline may still be being written: leave it for a later read.
            if (reader.eof())
            {
                reached_end = true;
                break;
            }
            reader.ignore();

            /// A bounded stream reads only the records that are complete within the size of the file at its start.
            const UInt64 next_position = offset + line.size() + 1;
            if (state.bound && next_position > *state.bound)
            {
                reached_end = true;
                break;
            }

            state.position = next_position;

            if (state.head.size() < consumed_head_size)
            {
                state.head.append(line, 0, consumed_head_size - state.head.size());
                if (state.head.size() < consumed_head_size)
                    state.head += '\n';
            }
            std::swap(line, last_record);
            has_last_record = true;

            if (state.skip_record_at_position)
            {
                /// It is the record at the offset of the cursor, which was already read.
                state.skip_record_at_position = false;
                continue;
            }

            if (skip_remaining_records)
            {
                state.last_offset = static_cast<Int64>(offset);
                continue;
            }

            exception_message.reset();
            ReadBufferFromString buf(last_record);
            const size_t new_rows = executor.execute(buf);
            state.last_offset = static_cast<Int64>(offset);

            for (size_t i = 0; i < new_rows; ++i)
            {
                for (size_t column_index = 0; column_index < virtual_columns.size(); ++column_index)
                {
                    const auto & name = virtual_header.getByPosition(column_index).name;
                    auto & column = virtual_columns[column_index];
                    if (name == "_filename")
                        column->insert(file_name);
                    else if (name == "_offset")
                        column->insert(offset);
                    else if (name == "_table")
                        column->insert(table_name);
                    else if (name == "_raw_record" && exception_message)
                        column->insertData(last_record.data(), last_record.size());
                    else if (name == "_error" && exception_message)
                        column->insertData(exception_message->data(), exception_message->size());
                    else
                        column->insertDefault();
                }
            }

            total_rows += new_rows;
        }

        if (has_last_record)
            state.last_record_hash = sipHash64(last_record);

        /// The file may have been truncated and written again after the check above, before or while it was read: then
        /// the records were read at the old position inside the new contents, and they may be parts of records. Verify
        /// that the file still has the contents that were read before this pass and the first bytes that were read in it:
        /// a rewrite changes them (it is the same check as above, done after the read), and then the records read
        /// in this pass are discarded and the file is read again from the beginning.
        auto file_columns = executor.getResultColumns();
        if (state.position != previous_position
            && contentsChanged(state.file->fd, file_name, state.head, previous_last_offset, previous_position, previous_last_record_hash))
        {
            LOG_DEBUG(log, "File {} was truncated and written again while it was read, reading it from the beginning", file_name);
            for (auto & column : virtual_columns)
                column->popBack(total_rows - previous_total_rows);
            total_rows = previous_total_rows;
            resetPosition(state);
            has_file_to_read_again = true;
            continue;
        }

        if (result_columns.empty() || result_columns.front()->empty())
            result_columns = std::move(file_columns);
        else
            for (size_t i = 0; i < result_columns.size(); ++i)
                result_columns[i]->insertRangeFrom(*file_columns[i], 0, file_columns[i]->size());

        if (reached_end && state.removed)
            drained_removed_files.push_back(inode);

        if (!skip_remaining_records && total_rows >= max_block_size)
        {
            next_inode = inode + 1;
            break;
        }
    }

    /// Close the files that left the directory and have no complete records left: a deleted file must not be held open.
    for (const UInt64 inode : drained_removed_files)
    {
        LOG_DEBUG(log, "File {} left the directory, closing it", files.at(inode).name);
        files.erase(inode);
    }

    if (!total_rows && !isCancelled() && !has_file_to_read_again)
    {
        if (bounded)
        {
            /// A pass without new records: everything up to the sizes at the start is read.
            reportFinalCursor();
            stream_finished = true;
        }
        else
        {
            /// Wait for new data until the next check of the directory, checking for cancellation of the query in the meantime.
            while (!isCancelled() && poll_watch.elapsedMilliseconds() < poll_timeout_ms)
                std::this_thread::sleep_for(std::chrono::milliseconds(std::min<UInt64>(100, poll_timeout_ms - poll_watch.elapsedMilliseconds())));
        }
    }

    if (!total_rows)
        return {};

    auto result_block = non_virtual_header.cloneWithColumns(std::move(result_columns));
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));
    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insert(column);

    auto converting_dag = ActionsDAG::makeConvertingActions(
        result_block.cloneEmpty().getColumnsWithTypeAndName(),
        getPort().getHeader().getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);
    ExpressionActions(std::move(converting_dag)).execute(result_block);

    return Chunk(result_block.getColumns(), result_block.rows());
}

}
