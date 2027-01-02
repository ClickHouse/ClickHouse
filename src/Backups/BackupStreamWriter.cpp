#include <Backups/BackupStreamWriter.h>

#include <Backups/BackupFileInfo.h>
#include <Backups/BackupStreamFormat.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IBackupEntry.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}


BackupStreamWriter::BackupStreamWriter(const BackupFactory::CreateParams & params_, std::unique_ptr<WriteBuffer> out_)
    : backup_name_for_logging(params_.backup_info.toStringForLogging())
    , uuid(params_.backup_uuid.value_or(UUIDHelpers::Nil))
    , backup_id(params_.backup_id)
    , timestamp(std::time(nullptr))
    , coordination(params_.backup_coordination)
    , read_settings(params_.read_settings)
    , log(getLogger("BackupStreamWriter"))
    , out(std::move(out_))
{
}

BackupStreamWriter::~BackupStreamWriter()
{
    std::lock_guard lock{mutex};
    if (!finalized)
        out->cancel();
}

const String & BackupStreamWriter::getMetadataSHA256() const
{
    /// The stream has no metadata file to take a digest of.
    static const String empty;
    return empty;
}

void BackupStreamWriter::writeHeaderIfNeeded()
{
    if (header_written)
        return;

    BackupStreamFormat::Header header;
    header.backup_uuid = uuid;
    header.timestamp = timestamp;

    const auto & file_infos = coordination->getFileInfos();
    header.files.reserve(file_infos.size());

    for (const auto & info : file_infos)
    {
        /// The stream is read once from the start to the end, so a file cannot be taken from another place of it,
        /// or from another backup.
        if (info.isReference())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Backup {}: A backup written as a stream cannot have a file which refers to another file ({} refers to {})",
                backup_name_for_logging,
                info.file_name,
                info.referenceTarget());

        if (info.hasObjectKey() || info.base_size)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Backup {}: A backup written as a stream has to contain the data of all its files, and {} does not",
                backup_name_for_logging,
                info.file_name);

        header.files.push_back(
            BackupStreamFormat::File{
                .name = StringWithMemoryTracking(std::string_view(info.file_name)),
                .size = info.size,
                .checksum = info.checksum,
                .encrypted_by_disk = info.encrypted_by_disk});

        if (info.size)
            ++num_files_with_contents_listed;
    }

    LOG_TRACE(log, "Writing the list of {} files of backup {}", header.files.size(), backup_name_for_logging);
    BackupStreamFormat::writeHeader(header, *out);
    header_written = true;
}

void BackupStreamWriter::writeFile(const BackupFileInfo & info, BackupEntryPtr entry)
{
    std::lock_guard lock{mutex};

    if (finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup is already finalized");

    writeHeaderIfNeeded();

    ++num_files;
    total_size += info.size;

    /// The header tells that the file is empty, and that is all there is to tell about it.
    if (!info.size)
        return;

    LOG_TRACE(log, "Writing file {} of {} bytes to the stream", info.file_name, info.size);

    writeStringBinary(info.file_name, *out);

    auto in = entry->getReadBuffer(read_settings);
    copyData(*in, *out, info.size);

    ++num_files_with_contents_written;
    ++num_entries;
    size_of_entries += info.size;
}

void BackupStreamWriter::writeFilePack(size_t, const PackMembers &)
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Backup {}: The setting `backup_use_packed_format` is not supported for a backup written as a stream",
        backup_name_for_logging);
}

void BackupStreamWriter::finalizeWriting()
{
    std::lock_guard lock{mutex};

    if (corrupted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup can't be finalized after an error happened");

    if (finalized)
        return;

    /// A backup with no files still has a header.
    writeHeaderIfNeeded();

    if (num_files_with_contents_written != num_files_with_contents_listed)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Backup {}: The stream lists {} files with contents, and {} were written",
            backup_name_for_logging,
            num_files_with_contents_listed,
            num_files_with_contents_written);

    BackupStreamFormat::writeEndMarker(*out);
    out->finalize();
    finalized = true;

    LOG_TRACE(log, "Finalized backup {}", backup_name_for_logging);
}

bool BackupStreamWriter::setIsCorrupted() noexcept
{
    try
    {
        std::lock_guard lock{mutex};

        if (finalized)
        {
            LOG_WARNING(log, "An error happened after the backup was sent completely, the backup must be correct");
            return false;
        }

        if (!corrupted)
        {
            LOG_WARNING(log, "An error happened, the backup won't be completed");
            corrupted = true;
            /// The reader finds out from the error that the query ends with: the stream is left without its end.
            out->cancel();
        }
        return true;
    }
    catch (...)
    {
        DB::tryLogCurrentException(log, "Caught exception while setting that the backup was corrupted");
        return false;
    }
}

void BackupStreamWriter::throwOpenedForWriting() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {} is being written as a stream, it cannot be read from", backup_name_for_logging);
}

bool BackupStreamWriter::directoryExists(const String &) const
{
    throwOpenedForWriting();
}

Strings BackupStreamWriter::listFiles(const String &, bool) const
{
    throwOpenedForWriting();
}

bool BackupStreamWriter::hasFiles(const String &) const
{
    throwOpenedForWriting();
}

bool BackupStreamWriter::fileExists(const String &) const
{
    throwOpenedForWriting();
}

bool BackupStreamWriter::fileExists(const SizeAndChecksum &) const
{
    throwOpenedForWriting();
}

UInt64 BackupStreamWriter::getFileSize(const String &) const
{
    throwOpenedForWriting();
}

UInt128 BackupStreamWriter::getFileChecksum(const String &) const
{
    throwOpenedForWriting();
}

IBackup::SizeAndChecksum BackupStreamWriter::getFileSizeAndChecksum(const String &) const
{
    throwOpenedForWriting();
}

std::unique_ptr<ReadBufferFromFileBase> BackupStreamWriter::readFile(const String &) const
{
    throwOpenedForWriting();
}

std::unique_ptr<ReadBufferFromFileBase> BackupStreamWriter::readFile(const String &, const SizeAndChecksum &) const
{
    throwOpenedForWriting();
}

size_t BackupStreamWriter::copyFileToDisk(const String &, DiskPtr, const String &, WriteMode, bool) const
{
    throwOpenedForWriting();
}

size_t BackupStreamWriter::copyFileToDisk(const SizeAndChecksum &, DiskPtr, const String &, WriteMode, bool) const
{
    throwOpenedForWriting();
}

}
