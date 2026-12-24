#include <Backups/BackupStreamReader.h>

#include <Backups/BackupPathUtils.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Disks/IDisk.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <algorithm>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
}

namespace ErrorCodes
{
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int CANNOT_RESTORE_TO_NONENCRYPTED_DISK;
    extern const int LOGICAL_ERROR;
    extern const int NOT_ENOUGH_SPACE;
}

namespace
{
    /// A file up to this size is kept aside in memory, a larger one in the temporary data of the query.
    constexpr size_t MAX_SIZE_OF_FILE_KEPT_IN_MEMORY = DBMS_DEFAULT_BUFFER_SIZE;

    /// The sizes of all files of a backup together are less than this, so that their sums do not overflow.
    constexpr UInt64 MAX_TOTAL_SIZE = 1ULL << 62;

    /// A restore asks for a buffer only to read a file as a whole into memory: it is the definition of a table
    /// or of another object. The other server tells the size of the file, so it is bounded: no definition is as large.
    constexpr UInt64 MAX_SIZE_OF_FILE_READ_AS_A_WHOLE = 16 * 1024 * 1024;

    String removeLeadingSlash(const String & path)
    {
        if (path.starts_with('/'))
            return path.substr(1);
        return path;
    }

    /// Reads a file kept aside in the temporary data. The read can outlive the backup, so it holds the file.
    class ReadBufferFromTemporaryFileOfBackup final : public ReadBufferFromFileDecorator
    {
    public:
        ReadBufferFromTemporaryFileOfBackup(
            std::shared_ptr<const TemporaryDataRawFile> file_, std::unique_ptr<SeekableReadBuffer> impl_, const String & file_name_)
            : ReadBufferFromFileDecorator(std::move(impl_), file_name_)
            , file(std::move(file_))
        {
        }

    private:
        const std::shared_ptr<const TemporaryDataRawFile> file;
    };
}


BackupStreamReader::BackupStreamReader(
    const String & backup_name_for_logging_, std::unique_ptr<ReadBuffer> in_, const ContextPtr & context_)
    : backup_name_for_logging(backup_name_for_logging_)
    , context(context_)
    , log(getLogger("BackupStreamReader"))
    , in(std::move(in_))
{
    auto header = BackupStreamFormat::readHeader(*in, backup_name_for_logging);

    uuid = header.backup_uuid;
    backup_id = toString(uuid);
    timestamp = header.timestamp;
    files = std::move(header.files);

    for (size_t i = 0; i != files.size(); ++i)
    {
        const auto & file = files[i];

        /// The names come from another server, and the restore makes paths on the local disks out of them.
        validateFileNameFromBackup(file.name, "name", backup_name_for_logging);

        /// The key is the name in `files`, which is not changed from now on.
        if (!index_by_name.emplace(std::string_view(file.name), i).second)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED, "Backup {}: The file {} is listed twice", backup_name_for_logging, quoteString(file.name));

        index_by_size_and_checksum.emplace(SizeAndChecksum{file.size, file.checksum}, i);

        /// The sizes come from another server as well: space is reserved by their sums.
        if (file.size > MAX_TOTAL_SIZE - total_size)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: The file {} has the size {}, which is too large to be a size of a file",
                backup_name_for_logging,
                quoteString(file.name),
                file.size);

        total_size += file.size;
        if (file.size)
            ++num_files_with_contents;
    }

    states.resize(files.size());
    num_files_left_in_stream = num_files_with_contents;

    if (auto query_temporary_data = context->getTempDataOnDisk())
        temporary_data = query_temporary_data->childScope(TemporaryDataMetrics{});

    LOG_TRACE(log, "Backup {} has {} files of {} bytes in total", backup_name_for_logging, files.size(), total_size);

    if (!num_files_left_in_stream)
    {
        BackupStreamFormat::readEndMarker(*in, backup_name_for_logging);
        if (!in->eof())
            throw Exception(ErrorCodes::BACKUP_DAMAGED, "Backup {}: There is data after the end of the stream", backup_name_for_logging);
        stream_ended = true;
    }
}

BackupStreamReader::~BackupStreamReader() = default;

const String & BackupStreamReader::getMetadataSHA256() const
{
    /// The stream has no metadata file to take a digest of.
    static const String empty;
    return empty;
}

size_t BackupStreamReader::getFileIndex(const String & file_name) const
{
    auto it = index_by_name.find(removeLeadingSlash(file_name));
    if (it == index_by_name.end())
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "Backup {}: Entry {} not found in the backup",
            backup_name_for_logging,
            quoteString(file_name));
    return it->second;
}

size_t BackupStreamReader::getFileIndex(const SizeAndChecksum & size_and_checksum) const
{
    auto it = index_by_size_and_checksum.find(size_and_checksum);
    if (it == index_by_size_and_checksum.end())
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "Backup {}: Entry with the size {} and the checksum {} not found in the backup",
            backup_name_for_logging,
            size_and_checksum.first,
            getHexUIntLowercase(size_and_checksum.second));
    return it->second;
}

bool BackupStreamReader::directoryExists(const String & directory) const
{
    return hasFiles(directory);
}

Strings BackupStreamReader::listFiles(const String & directory, bool recursive) const
{
    String prefix = removeLeadingSlash(directory);
    if (!prefix.empty() && !prefix.ends_with('/'))
        prefix += '/';

    /// The names with their first position in the stream. The names of one directory follow each other
    /// in `index_by_name`, which is how a name is found to be there already.
    VectorWithMemoryTracking<std::pair<size_t, std::string_view>> elements;

    for (auto it = index_by_name.lower_bound(prefix); it != index_by_name.end(); ++it)
    {
        std::string_view name = it->first;
        if (!name.starts_with(prefix))
            break;

        size_t end_pos = recursive ? std::string_view::npos : name.find('/', prefix.size());
        std::string_view element = name.substr(prefix.size(), end_pos == std::string_view::npos ? end_pos : end_pos - prefix.size());

        if (!elements.empty() && elements.back().second == element)
        {
            elements.back().first = std::min(elements.back().first, it->second);
            continue;
        }
        elements.emplace_back(it->second, element);
    }

    /// In the order of the stream, so that a reader which follows this order never waits for a file.
    std::sort(elements.begin(), elements.end());

    Strings res;
    res.reserve(elements.size());
    for (const auto & element : elements)
        res.emplace_back(element.second);
    return res;
}

bool BackupStreamReader::hasFiles(const String & directory) const
{
    String prefix = removeLeadingSlash(directory);
    if (!prefix.empty() && !prefix.ends_with('/'))
        prefix += '/';

    auto it = index_by_name.lower_bound(prefix);
    return it != index_by_name.end() && it->first.starts_with(prefix);
}

bool BackupStreamReader::fileExists(const String & file_name) const
{
    return index_by_name.contains(removeLeadingSlash(file_name));
}

bool BackupStreamReader::fileExists(const SizeAndChecksum & size_and_checksum) const
{
    return index_by_size_and_checksum.contains(size_and_checksum);
}

UInt64 BackupStreamReader::getFileSize(const String & file_name) const
{
    return files[getFileIndex(file_name)].size;
}

UInt128 BackupStreamReader::getFileChecksum(const String & file_name) const
{
    return files[getFileIndex(file_name)].checksum;
}

IBackup::SizeAndChecksum BackupStreamReader::getFileSizeAndChecksum(const String & file_name) const
{
    const auto & file = files[getFileIndex(file_name)];
    return {file.size, file.checksum};
}

void BackupStreamReader::checkStreamIsUsable() const
{
    if (stream_failed)
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: Cannot read from the stream after a failure in the middle of it",
            backup_name_for_logging);
}

void BackupStreamReader::readNameOfNextFile() const
{
    if (next_file_in_stream)
        return;

    String name;
    readStringBinary(name, *in, BackupStreamFormat::MAX_FILE_NAME_SIZE);

    auto it = index_by_name.find(name);
    if (it == index_by_name.end())
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: The stream has the file {}, which is not in the list of its files",
            backup_name_for_logging,
            quoteString(name));

    const size_t index = it->second;
    if (!files[index].size || states[index].location != Location::NOT_RECEIVED)
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: The stream has the file {} {}",
            backup_name_for_logging,
            quoteString(name),
            files[index].size ? "twice" : "with contents, and the list of files tells that it is empty");

    next_file_in_stream = index;
}

void BackupStreamReader::onNextFileRead() const
{
    next_file_in_stream.reset();
    --num_files_left_in_stream;

    if (num_files_left_in_stream)
        return;

    /// The other side has succeeded only if it sent the end: e.g. the sender of a backup `TO Client` is a query,
    /// and what comes after the last file tells if the query has failed.
    BackupStreamFormat::readEndMarker(*in, backup_name_for_logging);
    if (!in->eof())
        throw Exception(ErrorCodes::BACKUP_DAMAGED, "Backup {}: There is data after the end of the stream", backup_name_for_logging);
    stream_ended = true;
}

void BackupStreamReader::keepNextFileAside() const
{
    const size_t index = *next_file_in_stream;
    const auto & file = files[index];
    auto & state = states[index];

    ++num_files_kept_aside;
    size_of_files_kept_aside += file.size;

    if (file.size <= MAX_SIZE_OF_FILE_KEPT_IN_MEMORY)
    {
        state.contents.resize(file.size);
        in->readStrict(state.contents.data(), file.size);
        state.location = Location::IN_MEMORY;
    }
    else
    {
        if (!temporary_data)
            throw Exception(
                ErrorCodes::NOT_ENOUGH_SPACE,
                "Backup {}: The file {} of {} bytes has to be kept aside until it is asked for, "
                "and the server has no place for temporary data",
                backup_name_for_logging,
                quoteString(file.name),
                file.size);

        LOG_TRACE(log, "Keeping file {} of {} bytes aside in a temporary file", std::string_view(file.name), file.size);

        const size_t min_free_disk_space = context->getSettingsRef()[Setting::min_free_disk_space_for_temporary_data];
        auto temporary_file = std::make_unique<TemporaryDataRawFile>(temporary_data, file.size, min_free_disk_space);
        temporary_file->writeFrom(*in);
        state.temporary_file = std::move(temporary_file);
        state.location = Location::IN_TEMPORARY_FILE;
    }

    onNextFileRead();
}

void BackupStreamReader::readUntilFile(size_t index) const
{
    while (true)
    {
        if (stream_ended)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: The file {} is in the list of files, and the stream ended without it",
                backup_name_for_logging,
                quoteString(files[index].name));

        readNameOfNextFile();
        if (*next_file_in_stream == index)
            return;

        keepNextFileAside();
    }
}

std::unique_ptr<ReadBufferFromFileBase> BackupStreamReader::readFile(const String & file_name) const
{
    const size_t index = getFileIndex(file_name);
    const auto & file = files[index];

    if (!file.size)
    {
        num_read_files.fetch_add(1, std::memory_order_relaxed);
        return std::make_unique<ReadBufferFromOutsideMemoryFile>(String(file.name), std::string_view{});
    }

    if (file.size > MAX_SIZE_OF_FILE_READ_AS_A_WHOLE)
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: The file {} of {} bytes is too large to be read as a whole: the limit is {} bytes",
            backup_name_for_logging,
            quoteString(file.name),
            file.size,
            MAX_SIZE_OF_FILE_READ_AS_A_WHOLE);

    std::lock_guard lock{mutex};
    auto & state = states[index];

    if (state.location == Location::NOT_RECEIVED)
    {
        checkStreamIsUsable();
        try
        {
            readUntilFile(index);
            keepNextFileAside();
        }
        catch (...)
        {
            stream_failed = true;
            throw;
        }
    }

    if (state.location != Location::IN_MEMORY && state.location != Location::IN_TEMPORARY_FILE)
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "Backup {}: The file {} has been read from the stream already, and the stream gives a file only once",
            backup_name_for_logging,
            quoteString(file.name));

    num_read_files.fetch_add(1, std::memory_order_relaxed);
    num_read_bytes.fetch_add(file.size, std::memory_order_relaxed);

    if (state.location == Location::IN_MEMORY)
        return std::make_unique<ReadBufferFromOwnMemoryFile>(String(file.name), std::string_view(state.contents));

    return std::make_unique<ReadBufferFromTemporaryFileOfBackup>(
        state.temporary_file, state.temporary_file->read(std::min<size_t>(file.size, DBMS_DEFAULT_BUFFER_SIZE)), String(file.name));
}

std::unique_ptr<ReadBufferFromFileBase> BackupStreamReader::readFile(const String & file_name, const SizeAndChecksum &) const
{
    return readFile(file_name);
}

size_t BackupStreamReader::copyFileToDisk(
    const String & file_name, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const
{
    return copyFileToDiskImpl(getFileIndex(file_name), destination_disk, destination_path, write_mode, sync);
}

size_t BackupStreamReader::copyFileToDisk(
    const SizeAndChecksum & size_and_checksum, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const
{
    return copyFileToDiskImpl(getFileIndex(size_and_checksum), destination_disk, destination_path, write_mode, sync);
}

size_t BackupStreamReader::copyFileToDiskImpl(
    size_t index, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const
{
    const auto & file = files[index];
    const auto write_settings = context->getWriteSettings();

    if (!file.size)
    {
        /// The destination must exist afterwards either way, as with the other kinds of backups.
        if (write_mode == WriteMode::Rewrite || !destination_disk->existsFile(destination_path))
        {
            auto write_buffer = destination_disk->writeFile(destination_path, DBMS_DEFAULT_BUFFER_SIZE, write_mode, write_settings);
            write_buffer->finalize();
            if (sync)
                write_buffer->sync();
        }
        num_read_files.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    if (file.encrypted_by_disk && !destination_disk->getDataSourceDescription().is_encrypted)
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TO_NONENCRYPTED_DISK,
            "File {} is encrypted in the backup, it can be restored only to an encrypted disk",
            std::string_view(file.name));

    std::lock_guard lock{mutex};
    auto & state = states[index];

    if (state.location == Location::GIVEN_AWAY)
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "Backup {}: The file {} has been read from the stream already, and the stream gives a file only once",
            backup_name_for_logging,
            quoteString(file.name));

    const size_t buffer_size = std::min<size_t>(file.size, DBMS_DEFAULT_BUFFER_SIZE);
    auto write_buffer = file.encrypted_by_disk
        ? destination_disk->writeEncryptedFile(destination_path, buffer_size, write_mode, write_settings)
        : destination_disk->writeFile(destination_path, buffer_size, write_mode, write_settings);

    switch (state.location)
    {
        case Location::NOT_RECEIVED:
        {
            checkStreamIsUsable();
            try
            {
                readUntilFile(index);
                /// The usual way: straight from the stream to the destination.
                copyData(*in, *write_buffer, file.size);
                state.location = Location::GIVEN_AWAY;
                onNextFileRead();
            }
            catch (...)
            {
                stream_failed = true;
                write_buffer->cancel();
                throw;
            }
            break;
        }
        case Location::IN_MEMORY:
        {
            write_buffer->write(state.contents.data(), state.contents.size());
            state.contents = {};
            state.location = Location::GIVEN_AWAY;
            break;
        }
        case Location::IN_TEMPORARY_FILE:
        {
            auto read_buffer = state.temporary_file->read(buffer_size);
            copyData(*read_buffer, *write_buffer, file.size);
            state.temporary_file.reset();
            state.location = Location::GIVEN_AWAY;
            break;
        }
        case Location::GIVEN_AWAY:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected location of file {} of backup {}", std::string_view(file.name), backup_name_for_logging);
    }

    write_buffer->finalize();
    if (sync)
        write_buffer->sync();

    num_read_files.fetch_add(1, std::memory_order_relaxed);
    num_read_bytes.fetch_add(file.size, std::memory_order_relaxed);
    return file.size;
}

void BackupStreamReader::ensureComplete() const
{
    std::lock_guard lock{mutex};
    if (stream_ended)
        return;

    checkStreamIsUsable();

    try
    {
        while (!stream_ended)
        {
            readNameOfNextFile();
            keepNextFileAside();
        }
    }
    catch (...)
    {
        stream_failed = true;
        throw;
    }

    LOG_DEBUG(
        log,
        "Backup {} has been read to its end: {} files of {} bytes were read, and {} files of {} bytes of the stream "
        "were kept in memory or in temporary files (read by `readFile`, or asked for not in the order of the stream)",
        backup_name_for_logging,
        num_read_files.load(),
        num_read_bytes.load(),
        num_files_kept_aside,
        size_of_files_kept_aside);
}

void BackupStreamReader::throwOpenedForReading() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {} is being read from a stream, it cannot be written to", backup_name_for_logging);
}

void BackupStreamReader::writeFile(const BackupFileInfo &, BackupEntryPtr)
{
    throwOpenedForReading();
}

void BackupStreamReader::writeFilePack(size_t, const PackMembers &)
{
    throwOpenedForReading();
}

void BackupStreamReader::finalizeWriting()
{
    throwOpenedForReading();
}

}
