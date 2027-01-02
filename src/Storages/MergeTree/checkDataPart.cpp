#include <base/pathToString.h>
#include <Poco/Logger.h>
#include <optional>
#include <fmt/ranges.h>

#include <Poco/DirectoryIterator.h>

#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Compression/CompressedReadBuffer.h>
#include <IO/HashingReadBuffer.h>
#include <IO/S3Common.h>
#include <Common/CurrentMetrics.h>
#include <Common/NetException.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <IO/AzureBlobStorage/isRetryableAzureException.h>
#if USE_AZURE_BLOB_STORAGE
#include <azure/core/credentials/credentials.hpp>
#endif
#include <Poco/Net/NetException.h>

namespace CurrentMetrics
{
    extern const Metric ReplicatedChecks;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool check_part_use_direct_io;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
}

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_PART_TYPE;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_MUNMAP;
    extern const int CANNOT_MREMAP;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int UNEXPECTED_FILE_IN_DATA_PART;
    extern const int NO_FILE_IN_DATA_PART;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int BROKEN_PROJECTION;
    extern const int ABORTED;
    extern const int CANNOT_WRITE_TO_OSTREAM;
    extern const int CACHE_CANNOT_WRITE_TO_CACHE_DISK;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char check_data_part_retryable_error[];
    extern const char check_data_part_pause_after_block_read[];
    extern const char check_data_part_s3_access_denied[];
}


bool isNotEnoughMemoryErrorCode(int code)
{
    /// Don't count the part as broken if there is not enough memory to load it.
    /// In fact, there can be many similar situations.
    /// But it is OK, because there is a safety guard against deleting too many parts.
    return code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY
        || code == ErrorCodes::CANNOT_MUNMAP
        || code == ErrorCodes::CANNOT_MREMAP;
}

bool isRetryableException(std::exception_ptr exception_ptr)
{
    try
    {
        rethrow_exception(std::move(exception_ptr));
    }
#if USE_AWS_S3
    catch (const S3Exception & s3_exception)
    {
        return s3_exception.isRetryableError() || s3_exception.isAccessTokenExpiredError();
    }
#endif
#if USE_AZURE_BLOB_STORAGE
    catch (const Azure::Core::RequestFailedException & e)
    {
        return isRetryableAzureException(e);
    }
    catch (const Azure::Core::Credentials::AuthenticationException &)
    {
        /// AuthenticationException (token/RBAC not ready) is transient; separate catch — it isn't a RequestFailedException.
        return true;
    }
#endif
    catch (const ErrnoException & e)
    {
        return e.getErrno() == EMFILE
            || e.getErrno() == ENOMEM
            || isNotEnoughMemoryErrorCode(e.code())
            || e.code() == ErrorCodes::NETWORK_ERROR
            || e.code() == ErrorCodes::SOCKET_TIMEOUT
            || e.code() == ErrorCodes::CANNOT_SCHEDULE_TASK
            || e.code() == ErrorCodes::ABORTED;

    }
    catch (const NetException &)
    {
        return true;
    }
    catch (const Coordination::Exception & e)
    {
        return Coordination::isHardwareError(e.code);
    }
    catch (const Exception & e)
    {
        return isNotEnoughMemoryErrorCode(e.code())
            || e.code() == ErrorCodes::NETWORK_ERROR
            || e.code() == ErrorCodes::SOCKET_TIMEOUT
            || e.code() == ErrorCodes::CANNOT_SCHEDULE_TASK
            || e.code() == ErrorCodes::ABORTED
            || e.code() == ErrorCodes::CANNOT_WRITE_TO_OSTREAM
            || e.code() == ErrorCodes::CACHE_CANNOT_WRITE_TO_CACHE_DISK;
    }
    catch (const std::filesystem::filesystem_error & e)
    {
        return e.code() == std::errc::no_space_on_device ||
            e.code() == std::errc::read_only_file_system ||
            e.code() == std::errc::too_many_files_open_in_system ||
            e.code() == std::errc::operation_not_permitted ||
            e.code() == std::errc::device_or_resource_busy ||
            e.code() == std::errc::permission_denied ||
            e.code() == std::errc::too_many_files_open ||
            e.code() == std::errc::text_file_busy ||
            e.code() == std::errc::timed_out ||
            e.code() == std::errc::not_enough_memory ||
            e.code() == std::errc::not_supported ||
            e.code() == std::errc::too_many_links ||
            e.code() == std::errc::too_many_symbolic_link_levels;
    }
    catch (const Poco::Net::NetException &)
    {
        return true;
    }
    catch (const Poco::TimeoutException &)
    {
        return true;
    }
    catch (...)
    {
        /// In fact, there can be other similar situations.
        /// But it is OK, because there is a safety guard against deleting too many parts.
        return false;
    }
}

bool isIOErrorException(std::exception_ptr exception_ptr)
{
    try
    {
        rethrow_exception(exception_ptr);
    }
    catch (const ErrnoException & e)
    {
        return e.getErrno() == EIO;
    }
    catch (const std::filesystem::filesystem_error & e)
    {
        return e.code() == std::errc::io_error;
    }
    catch (...)
    {
        /// Ok: any other exception is not an I/O error.
        return false;
    }
}

/// A query that was killed or hit `max_execution_time` can throw from inside a part read, e.g. from
/// `FileSegment::wait`, from the S3 client or from the marks loader. Such an exception says nothing
/// about the data on disk, so a reader must not report the part as broken because of it.
/// This is deliberately not part of `isRetryableException`: inside `checkDataPart` a retryable
/// exception yields empty checksums, and a cancelled `CHECK TABLE` would then pass an unchecked part.
bool isQueryCancellation(std::exception_ptr exception_ptr)
{
    try
    {
        rethrow_exception(exception_ptr);
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::QUERY_WAS_CANCELLED
            || e.code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
            || e.code() == ErrorCodes::TIMEOUT_EXCEEDED;
    }
    catch (...)
    {
        /// Ok: only a `DB::Exception` can carry a cancellation code.
        return false;
    }
}

/// Like `ReadBuffer::ignoreAll`, but gives up as soon as `is_cancelled` returns true. The flag is polled
/// between buffer fills, so a stop request is observed within one block instead of at the end of the file.
/// A check that reads a column file of tens of gigabytes from object storage would otherwise block
/// `ReplicatedMergeTreePartCheckThread::stop`, and with it the replica restart that called it, until the
/// whole file has been read.
static void ignoreAllUnlessCancelled(ReadBuffer & buf, const std::function<bool()> & is_cancelled)
{
    while (!is_cancelled() && !buf.eof())
    {
        buf.ignore(buf.available());
        /// Used only by tests to hold a check in the middle of a file. The guard keeps the failpoint lookup,
        /// which takes a process-wide lock, out of the loop on servers that have never enabled a failpoint.
        if (FailPointInjection::hasAnyFailPointBeenRegistered())
            FailPointInjection::pauseFailPoint(FailPoints::check_data_part_pause_after_block_read);
    }
}

bool isObjectStorageNotFoundException(std::exception_ptr exception_ptr)
{
    try
    {
        rethrow_exception(exception_ptr);
    }
#if USE_AWS_S3
    catch (const S3Exception & s3_exception)
    {
        /// Only the codes `unretryable_errors` (S3Common.cpp) actually classifies as
        /// non-retryable: `RESOURCE_NOT_FOUND` is retryable there and already gets the
        /// budget, and `NO_SUCH_BUCKET` is a whole-storage condition, not a per-object one.
        return s3_exception.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY;
    }
#endif
#if USE_AZURE_BLOB_STORAGE
    catch (const Azure::Core::RequestFailedException & e)
    {
        /// Azure answers 404 for a missing container too, which is a whole-storage condition
        /// rather than a per-object one, so exclude it just like S3's `NO_SUCH_BUCKET`.
        return e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound && e.ErrorCode != "ContainerNotFound";
    }
#endif
    catch (...)
    {
        /// Ok to answer "not a not-found" here: this only classifies, the caller keeps the
        /// exception and decides what to do with it.
        return false;
    }
}

static IMergeTreeDataPart::Checksums checkDataPart(
    MergeTreeData::DataPartPtr data_part,
    const IDataPartStorage & data_part_storage,
    const NamesAndTypesList & columns_list,
    const MergeTreeDataPartType & part_type,
    const NameSet & files_without_checksums,
    const ReadSettings & read_settings,
    bool require_checksums,
    std::function<bool()> is_cancelled,
    bool & is_broken_projection,
    bool throw_on_broken_projection)
{
    /** Responsibility:
      * - read list of columns from columns.txt;
      * - read checksums if exist;
      * - validate list of columns and checksums
      */

    CurrentMetrics::Increment metric_increment{CurrentMetrics::ReplicatedChecks};
    Poco::Logger * log = &Poco::Logger::get("checkDataPart");

    /// Test-only: make checkDataPart's read raise a retryable error, after the part is on disk.
    fiu_do_on(FailPoints::check_data_part_retryable_error,
    {
        throw Poco::TimeoutException("Injected transient error into checkDataPart");
    });

#if USE_AWS_S3
    /// Test-only: an S3 authentication error, as with an expired or rotated credential.
    fiu_do_on(FailPoints::check_data_part_s3_access_denied,
    {
        throw S3Exception(Aws::S3::S3Errors::ACCESS_DENIED, "Injected S3 access denied error into checkDataPart");
    });
#endif

    /// `O_DIRECT` is chosen by the read hint, so it has to be the file size. The file is read through the disk,
    /// because the part storage reads the `skp_idx.packed` index through the page cache.
    auto read_file = [&read_settings](const IDataPartStorage & storage, const String & name) -> std::unique_ptr<ReadBufferFromFileBase>
    {
        if (read_settings.local_fs_settings.direct_io_threshold)
        {
            if (const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&storage))
            {
                auto disk = disk_storage->getDisk();
                const String path = pathToString(pathFromString(storage.getRelativePath()) / pathFromString(name));
                if (disk->existsFile(path))
                {
                    size_t size = disk->getFileSize(path);
                    return disk->readFile(path, read_settings.adjustBufferSize(size), size);
                }
            }
        }
        return storage.readFile(name, read_settings, std::nullopt);
    };

    NamesAndTypesList columns_txt;

    {
        auto buf = read_file(data_part_storage, "columns.txt");
        columns_txt.readText(*buf);
        assertEOF(*buf);
    }

    if (columns_txt != columns_list)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Columns doesn't match in part {}. Expected: {}. Found: {}",
            data_part_storage.getFullPath(), columns_list.toString(), columns_txt.toString());

    /// Real checksums based on contents of data. Must correspond to checksums.txt. If not - it means the data is broken.
    IMergeTreeDataPart::Checksums checksums_data;

    /// This function calculates checksum for both compressed and decompressed contents of compressed file.
    /// The result is partial if the check was cancelled during the read; the callers check for that
    /// before the checksums are compared to anything.
    auto checksum_compressed_file = [&read_file, &is_cancelled](const IDataPartStorage & data_part_storage_, const String & file_path)
    {
        auto file_buf = read_file(data_part_storage_, file_path);
        HashingReadBuffer compressed_hashing_buf(*file_buf);
        CompressedReadBuffer uncompressing_buf(compressed_hashing_buf, /* allow_different_codecs */ true);
        HashingReadBuffer uncompressed_hashing_buf(uncompressing_buf);

        ignoreAllUnlessCancelled(uncompressed_hashing_buf, is_cancelled);
        return IMergeTreeDataPart::Checksums::Checksum
        {
            compressed_hashing_buf.count(), compressed_hashing_buf.getHash(),
            uncompressed_hashing_buf.count(), uncompressed_hashing_buf.getHash()
        };
    };

    SerializationInfoByName serialization_infos({});
    if (data_part_storage.existsFile(IMergeTreeDataPart::SERIALIZATION_FILE_NAME))
    {
        try
        {
            auto serialization_file = read_file(data_part_storage, IMergeTreeDataPart::SERIALIZATION_FILE_NAME);
            serialization_infos = SerializationInfoByName::readJSON(columns_txt, *serialization_file);
        }
        catch (...)
        {
            if (isIOErrorException(std::current_exception()) || isRetryableException(std::current_exception()))
                throw;

            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Failed to load file {} of data part {}, with error {}",
                IMergeTreeDataPart::SERIALIZATION_FILE_NAME,
                data_part->name,
                getCurrentExceptionMessage(true));
        }
    }

    auto get_serialization = [&serialization_infos](const auto & column)
    {
        auto it = serialization_infos.find(column.name);
        return it == serialization_infos.end()
            ? column.type->getSerialization(serialization_infos.getSettings())
            : column.type->getSerialization(*it->second);
    };

    /// This function calculates only checksum of file content (compressed or uncompressed).
    auto checksum_file = [&](const String & file_name)
    {
        auto file_buf = read_file(data_part_storage, file_name);
        HashingReadBuffer hashing_buf(*file_buf);
        ignoreAllUnlessCancelled(hashing_buf, is_cancelled);
        checksums_data.files[file_name] = IMergeTreeDataPart::Checksums::Checksum(hashing_buf.count(), hashing_buf.getHash());
    };

    /// Do not check uncompressed for projections. But why?
    bool check_uncompressed = !data_part->isProjectionPart();

    /// First calculate checksums for columns data
    if (part_type == MergeTreeDataPartType::Compact)
    {
        checksum_file(MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION);
        /// Uncompressed checksums in compact parts are computed in a complex way.
        /// We check only checksum of compressed file.
        check_uncompressed = false;
    }
    else if (part_type == MergeTreeDataPartType::Wide)
    {
        /// Column files are never in `skp_idx.packed`, but the part storage reads its index through the page cache
        /// to look up a column named `skp_idx_*`. So with `O_DIRECT` the streams are looked up in the directory listing.
        const bool lookup_in_listing = read_settings.local_fs_settings.direct_io_threshold != 0;
        IMergeTreeDataPart::Checksums files_in_listing;
        if (lookup_in_listing)
            for (auto it = data_part_storage.iterate(); it->isValid(); it->next())
                files_in_listing.files[it->name()];

        const auto & cols_substreams = data_part->getColumnsSubstreams();
        if (!cols_substreams.empty())
        {
            /// Use columns_substreams.txt as the source of truth for substream file names.
            /// This is more reliable than enumerateStreams for types with dynamic structure (JSON, Dynamic)
            /// because enumerateStreams requires deserialization state to correctly enumerate dynamic substreams.
            size_t col_idx = 0;
            for (const auto & column : columns_list)
            {
                const auto & substreams = cols_substreams.getColumnSubstreams(col_idx);
                for (const auto & substream : substreams)
                {
                    if (is_cancelled())
                        return {};

                    auto stream_name = lookup_in_listing
                        ? IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", files_in_listing)
                        : IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", data_part_storage);
                    if (!stream_name)
                        throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                            "There is no file for column '{}' (substream {}) in data part '{}'",
                            column.name, substream, data_part->name);

                    auto file_name = *stream_name + ".bin";
                    checksums_data.files[file_name] = checksum_compressed_file(data_part_storage, file_name);
                }
                ++col_idx;
            }
        }
        else
        {
            /// Fallback for old parts without columns_substreams.txt.
            /// Don't enumerate dynamic streams because we don't have the proper deserialization state.
            /// Dynamic stream files will still be verified by the subsequent directory-level check
            /// against checksums.txt.
            ISerialization::EnumerateStreamsSettings settings;
            settings.enumerate_dynamic_streams = false;
            for (const auto & column : columns_list)
            {
                auto serialization = get_serialization(column);
                auto data = ISerialization::SubstreamData(serialization).withType(column.type);
                serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & substream_path)
                {
                    if (is_cancelled())
                        return;

                    if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                        return;

                    auto stream_name = lookup_in_listing
                        ? IMergeTreeDataPart::getStreamNameForColumn(column, substream_path, ".bin", files_in_listing, data_part->storage.getSettings())
                        : IMergeTreeDataPart::getStreamNameForColumn(column, substream_path, ".bin", data_part_storage, data_part->storage.getSettings());

                    if (!stream_name)
                        throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                            "There is no file for column '{}' in data part '{}'",
                            column.name, data_part->name);

                    auto file_name = *stream_name + ".bin";
                    checksums_data.files[file_name] = checksum_compressed_file(data_part_storage, file_name);
                }, data);
            }
        }
    }
    else
    {
        throw Exception(ErrorCodes::UNKNOWN_PART_TYPE, "Unknown type in part {}", data_part_storage.getFullPath());
    }

    /// The checksums gathered so far are partial once the check has been cancelled.
    if (is_cancelled())
        return {};

    /// Checksums from the rest files listed in checksums.txt. May be absent. If present, they are subsequently compared with the actual data checksums.
    IMergeTreeDataPart::Checksums checksums_txt;

    if (require_checksums || data_part_storage.existsFile("checksums.txt"))
    {
        auto buf = read_file(data_part_storage, "checksums.txt");

        /// An existing but empty `checksums.txt` (left by an interrupted repair) lists nothing, the same
        /// as an absent one, unless the caller requires the checksums. `IMergeTreeDataPart::loadChecksums`
        /// relies on it to recalculate the checksums of such a part without removing the file first:
        /// under `leader_election` a part that is being loaded leaves the file in place.
        if (require_checksums || !buf->eof())
        {
            checksums_txt.read(*buf);
            assertEOF(*buf);
        }
    }

    NameSet projections_on_disk;
    const auto & checksums_txt_files = checksums_txt.files;
    for (auto it = data_part_storage.iterate(); it->isValid(); it->next())
    {
        if (is_cancelled())
            return {};

        auto file_name = it->name();

        /// Skip temporary metadata files (e.g. checksums.txt.tmp) that an interrupted metadata
        /// rewrite may have left behind. They are not part of the part's data and must not be
        /// checksummed: doing so would record a file that the next rewrite deletes, making the
        /// recalculated checksums self-invalidating.
        if (file_name.ends_with(".tmp"))
            continue;

        /// We will check projections later.
        if (data_part_storage.existsDirectory(file_name) && file_name.ends_with(".proj"))
        {
            projections_on_disk.insert(file_name);
            continue;
        }

        /// Written next to `txn_version.txt` and renamed over it while the part's version changes.
        if (file_name == VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
            continue;

        auto checksum_it = checksums_data.files.find(file_name);
        /// Skip files that we already calculated. Also skip metadata files that are not checksummed.
        if (checksum_it == checksums_data.files.end() && !files_without_checksums.contains(file_name))
        {
            auto txt_checksum_it = checksums_txt_files.find(file_name);
            if ((txt_checksum_it != checksums_txt_files.end() && txt_checksum_it->second.is_compressed)
                || file_name.ends_with(".bin"))
            {
                /// If we know from checksums.txt that the file is compressed, or it has the .bin extension
                /// (all .bin files in MergeTree are compressed), compute both compressed and uncompressed checksums.
                /// The .bin check is important for dynamic stream files that may not be visited
                /// during enumerateStreams when columns_substreams.txt is absent.
                checksums_data.files[file_name] = checksum_compressed_file(data_part_storage, file_name);
            }
            else
            {
                /// The file is not compressed.
                checksum_file(file_name);
            }
        }
    }

    std::string broken_projections_message;
    for (const auto & [name, projection] : data_part->getProjectionParts())
    {
        if (is_cancelled())
            return {};

        auto projection_file = name + ".proj";

        IMergeTreeDataPart::Checksums projection_checksums;
        try
        {
            bool noop = false;
            auto projection_storage = data_part_storage.getProjection(projection_file);

            /// A projection part that failed to load before its columns were set (e.g. because of a
            /// corrupted serialization.json) has an empty column list. Checking against it would
            /// report a misleading "columns don't match" error and hide the real corruption, so
            /// read the expected columns from the part's own columns.txt in that case. The current
            /// projection metadata would not do: existing parts can legitimately lag behind it
            /// after an ALTER (readable through alter conversions). If
            /// columns.txt itself is unreadable, this throws the actual problem into the catch
            /// below.
            NamesAndTypesList projection_columns = projection->getColumns();
            if (projection_columns.empty())
            {
                auto buf = read_file(*projection_storage, "columns.txt");
                projection_columns.readText(*buf);
                assertEOF(*buf);
            }

            projection_checksums = checkDataPart(
                projection, *projection_storage,
                projection_columns, projection->getType(),
                projection->getFileNamesWithoutChecksums(),
                read_settings, require_checksums, is_cancelled, noop, /* throw_on_broken_projection */false);

            if (String reason = data_part->getProjectionPartDeletedRowsReason(*projection); !reason.empty())
                throw Exception(ErrorCodes::BROKEN_PROJECTION, "{}", reason);
        }
        catch (...)
        {
            if (isRetryableException(std::current_exception()))
                throw;

            is_broken_projection = true;
            projections_on_disk.erase(projection_file);
            checksums_txt.remove(projection_file);

            const auto exception_message = getCurrentExceptionMessage(true);

            if (!projection->is_broken)
            {
                LOG_WARNING(log, "Marking projection {} as broken ({}). Reason: {}",
                            name, projection_file, exception_message);
                projection->setBrokenReason(exception_message, getCurrentExceptionCode());
            }

            if (throw_on_broken_projection)
            {
                if (!broken_projections_message.empty())
                    broken_projections_message += "\n";

                broken_projections_message += fmt::format(
                    "Part `{}` has broken projection `{}` (error: {})",
                    data_part->name, name, exception_message);
            }

            continue;
        }

        checksums_data.files[projection_file] = IMergeTreeDataPart::Checksums::Checksum(
            projection_checksums.getTotalSizeOnDisk(),
            projection_checksums.getTotalChecksumUInt128());

        projections_on_disk.erase(projection_file);
    }

    /// Handle unknown projections: on disk and in checksums but not in the
    /// part's projection list (e.g. a projection was dropped while the part
    /// was detached, then re-attached, or an INSERT that had started before
    /// `DROP PROJECTION` committed wrote the part afterwards).  Remove them
    /// from checksums_txt so that the checkEqual below does not fail, and mark
    /// the part as having a broken projection so the caller can handle it
    /// gracefully.
    if (!projections_on_disk.empty())
    {
        is_broken_projection = true;

        for (auto it = projections_on_disk.begin(); it != projections_on_disk.end();)
        {
            /// A directory the part itself lists in its `checksums.txt` was written deliberately, with
            /// a projection the table has since dropped; the part is intact and has to keep passing the
            /// check. Drop it from the unexpected set as well, or the `require_checksums` branch below
            /// reports the part as broken - which is what happens to every mutation descendant of such
            /// a part, because a mutation hardlinks the directory and is checked with checksums
            /// required. A directory that the part does not list is a leftover nobody wrote as part of
            /// it, so it stays unexpected.
            if (checksums_txt.files.contains(*it))
            {
                checksums_txt.remove(*it);
                it = projections_on_disk.erase(it);
            }
            else
            {
                ++it;
            }
        }
    }

    /// Also handle leftover checksums entries for projections that are unknown to the current metadata
    /// and were not found on disk either: their directory can legitimately be absent (a projection
    /// dropped while the part was detached and re-attached, or a fetched part whose dropped-projection
    /// directory was not transferred), while the stale entry survives in checksums.txt. Known
    /// projections were validated above and left a computed checksum, so any .proj still listed without
    /// one refers to such a removed projection. Drop it so the base-part checkEqual below does not fail,
    /// while base files (and known projections) keep their mismatches fatal.
    {
        Names removed_projection_files;
        for (const auto & [name, _] : checksums_txt.files)
            if (name.ends_with(".proj") && !checksums_data.files.contains(name))
                removed_projection_files.push_back(name);

        if (!removed_projection_files.empty())
        {
            is_broken_projection = true;
            for (const auto & projection_file : removed_projection_files)
                checksums_txt.remove(projection_file);
        }
    }

    if (throw_on_broken_projection)
    {
        if (!broken_projections_message.empty())
        {
            throw Exception(ErrorCodes::BROKEN_PROJECTION, "{}", broken_projections_message);
        }

        if (require_checksums && !projections_on_disk.empty())
        {
            throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART,
                "Found unexpected projection directories: {}",
                fmt::join(projections_on_disk, ","));
        }
    }

    if (is_cancelled())
        return {};

    if (require_checksums || !checksums_txt.files.empty())
        checksums_txt.checkEqual(checksums_data, check_uncompressed, data_part->name);

    return checksums_data;
}

/// Packed parts and object storages read the files of a part in their own way.
static bool isCheckedWithDirectIO(const IMergeTreeDataPart & part)
{
    const auto & storage = part.getDataPartStorage();
    return (*part.storage.getSettings())[MergeTreeSetting::check_part_use_direct_io]
        && isFullPartStorage(storage)
        && storage.getDiskType() == "local";
}

IMergeTreeDataPart::Checksums checkDataPart(
    MergeTreeData::DataPartPtr data_part,
    bool require_checksums,
    bool & is_broken_projection,
    std::function<bool()> is_cancelled,
    bool throw_on_broken_projection,
    bool allow_direct_io)
{
    /// If check of part has failed and it is stored on disk with cache
    /// try to drop cache and check it once again because maybe the cache
    /// is broken not the part itself.
    auto drop_cache_and_check = [&]
    {
        const auto & data_part_storage = data_part->getDataPartStorage();
        auto cache_name = data_part_storage.getCacheName();

        if (!cache_name)
            throw;

        LOG_DEBUG(
            getLogger("checkDataPart"),
            "Will drop cache for data part {} and will check it once again", data_part->name);

        auto object_storage = dynamic_cast<const DataPartStorageOnDiskBase &>(data_part_storage).getDisk()->getObjectStorage();
        for (auto it = data_part_storage.iterate(); it->isValid(); it->next())
        {
            auto file_name = it->name();
            if (!data_part_storage.existsDirectory(file_name))
            {
                auto remote_paths = data_part_storage.getRemotePaths(file_name);
                for (const auto & remote_path : remote_paths)
                    object_storage->removeCacheIfExists(remote_path);
            }
        }

        ReadSettings read_settings;
        read_settings.disableCaches();
        read_settings.remote_fs_settings.prefetch = false;
        read_settings.local_fs_settings.method = LocalFSReadMethod::pread;

        try
        {
            return checkDataPart(
                data_part,
                data_part_storage,
                data_part->getColumns(),
                data_part->getType(),
                data_part->getFileNamesWithoutChecksums(),
                read_settings,
                require_checksums,
                is_cancelled,
                is_broken_projection,
                throw_on_broken_projection);
        }
        catch (...)
        {
            if (isRetryableException(std::current_exception()))
            {
                LOG_DEBUG(
                    getLogger("checkDataPart"),
                    "Got retriable error {} checking data part {}, will rethrow", getCurrentExceptionMessage(false), data_part->name);

                /// Transient error (memory limit, retryable Azure 403/timeout): rethrow so the caller retries later instead of treating the part as verified; a genuinely broken part still surfaces on retry.
                throw;
            }
            throw;
        }

    };

    try
    {
        ReadSettings read_settings;
        if (allow_direct_io && isCheckedWithDirectIO(*data_part))
        {
            read_settings.local_fs_settings.direct_io_threshold = 1;
            read_settings.local_fs_settings.buffer_size = 4 * 1024 * 1024;
        }

        return checkDataPart(
            data_part,
            data_part->getDataPartStorage(),
            data_part->getColumns(),
            data_part->getType(),
            data_part->getFileNamesWithoutChecksums(),
            read_settings,
            require_checksums,
            is_cancelled,
            is_broken_projection,
            throw_on_broken_projection);
    }
    catch (...)
    {
        if (isRetryableException(std::current_exception()))
        {
            LOG_DEBUG(
                getLogger("checkDataPart"),
                "Got retriable error {} checking data part {}, will rethrow", getCurrentExceptionMessage(false), data_part->name);

            /// Transient error (memory limit, retryable Azure 403/timeout): rethrow so the caller retries later instead of treating the part as verified; a genuinely broken part still surfaces on retry.
            throw;
        }
        return drop_cache_and_check();
    }
}

}
