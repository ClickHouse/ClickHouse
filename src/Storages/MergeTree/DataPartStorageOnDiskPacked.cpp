#include <base/pathToString.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>

#include <IO/Expect404ResponseScope.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadPipeline.h>
#include <IO/WriteSettings.h>
#include <IO/ReadHelpers.h>
#include <IO/copyData.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/IDiskTransaction.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

namespace ProfileEvents
{
    extern const Event ExternalPackedPartWriterCompressedBytes;
    extern const Event ExternalPackedPartWriterUncompressedBytes;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForPackedParts;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NOT_INITIALIZED;
    extern const int FILE_DOESNT_EXIST;
}

DataPartStorageOnDiskPacked::DataPartStorageOnDiskPacked(
    VolumePtr volume_,
    std::string root_path_,
    std::string part_dir_,
    DiskTransactionPtr transaction_,
    const ReadSettings & read_settings_,
    bool initialize)
    : DataPartStorageOnDiskBase(std::move(volume_), std::move(root_path_), std::move(part_dir_), std::move(transaction_))
{
    if (initialize)
        resetReader(read_settings_);
    if (transaction)
        resetWriterFromTransaction();
}

DataPartStorageOnDiskPacked::DataPartStorageOnDiskPacked(
    VolumePtr volume_,
    std::string root_path_,
    std::string part_dir_,
    const ReadSettings & read_settings_,
    bool initialize_)
    : DataPartStorageOnDiskBase(std::move(volume_), std::move(root_path_), std::move(part_dir_))
{
    auto component_guard = Coordination::setCurrentComponent("DataPartStorageOnDiskPacked::DataPartStorageOnDiskPacked");
    if (initialize_)
        resetReader(read_settings_);
}

MutableDataPartStoragePtr DataPartStorageOnDiskPacked::create(
    VolumePtr volume_, std::string root_path_, std::string part_dir_, bool initialize_) const // NOLINT
{
    return std::make_shared<DataPartStorageOnDiskPacked>(std::move(volume_), std::move(root_path_), std::move(part_dir_), getReadSettings(), initialize_);
}

MutableDataPartStoragePtr DataPartStorageOnDiskPacked::getProjection(const std::string & name, bool use_parent_transaction) // NOLINT
{
    auto projection = std::shared_ptr<DataPartStorageOnDiskPacked>(new DataPartStorageOnDiskPacked(volume, pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)), name, use_parent_transaction ? transaction : nullptr, getReadSettings()));
    if (projection->writer && temporary_data_for_transaction)
    {
        projection->temporary_data_for_transaction = temporary_data_for_transaction;
        projection->setTemporaryDataToWriter();
    }
    return projection;
}

MutableDataPartStoragePtr DataPartStorageOnDiskPacked::getProjectionNoInitialize(const std::string & name, bool use_parent_transaction) // NOLINT
{
    auto projection = std::shared_ptr<DataPartStorageOnDiskPacked>(new DataPartStorageOnDiskPacked(volume, pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)), name, use_parent_transaction ? transaction : nullptr, getReadSettings(), false));
    if (projection->writer && temporary_data_for_transaction)
    {
        projection->temporary_data_for_transaction = temporary_data_for_transaction;
        projection->setTemporaryDataToWriter();
    }
    return projection;
}

DataPartStoragePtr DataPartStorageOnDiskPacked::getProjection(const std::string & name) const
{
    return std::make_shared<DataPartStorageOnDiskPacked>(volume, pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)), name, getReadSettings());
}

bool DataPartStorageOnDiskPacked::exists() const
{
    return volume->getDisk()->existsFileOrDirectory(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)));
}

bool DataPartStorageOnDiskPacked::existsDirectory(const std::string & file_name) const
{
    /// Only probe the real filesystem for files that are actually written as separate on-disk entries
    /// (projections and the handful of separate metadata files). Logical files packed inside data.packed
    /// have no filesystem entry of their own, and some of them (e.g. a column with a very long name)
    /// exceed the OS filename limit, so probing them would throw ENAMETOOLONG instead of returning false
    /// and wrongly mark the part broken during checkConsistency.
    if (isWrittenSeparately(file_name))
        return volume->getDisk()->existsDirectory(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)));
    return false;
}

class DataPartStorageIteratorOnDiskPacked final : public IDataPartStorageIterator
{
public:
    DataPartStorageIteratorOnDiskPacked(
        Names files_, DiskPtr disk_,
        const String & root_path_, const String & part_dir_)
        : files(std::move(files_))
        , files_it(files.begin())
        , disk(std::move(disk_))
        , dir_it(disk->iterateDirectory(pathToGenericString(pathFromString(root_path_) / pathFromString(part_dir_))))
        , part_dir(part_dir_)
    {
    }

    void next() override
    {
        if (files_it == files.end())
        {
            skipDataFile();
            dir_it->next();
            return;
        }

        ++files_it;
    }

    [[nodiscard]] bool isValid() const override
    {
        if (files_it == files.end())
        {
            skipDataFile();
            return dir_it->isValid();
        }

        return true;
    }

    [[nodiscard]] bool isFile() const override
    {
        if (files_it == files.end())
        {
            skipDataFile();
            return dir_it->isValid() && disk->existsFile(dir_it->path());
        }

        return true;
    }

    [[nodiscard]] std::string name() const override
    {
        if (files_it == files.end())
        {
            skipDataFile();
            return dir_it->name();
        }

        return *files_it;
    }

    [[nodiscard]] std::string path() const override
    {
        if (files_it == files.end())
        {
            skipDataFile();
            return dir_it->path();
        }

        return pathToGenericString(pathFromString(part_dir) / pathFromString(*files_it));
    }

private:
    void skipDataFile() const
    {
        if (dir_it->isValid()
            && dir_it->name() == DataPartStorageOnDiskPacked::DATA_FILE_NAME)
            dir_it->next();
    }

    Names files;
    Names::const_iterator files_it;

    DiskPtr disk;
    DirectoryIteratorPtr dir_it;
    String part_dir;
};

DataPartStorageIteratorPtr DataPartStorageOnDiskPacked::iterate() const
{
    auto current_reader = reader.get();
    auto files = current_reader ? current_reader->getFileNames() : Names{};
    return std::make_unique<DataPartStorageIteratorOnDiskPacked>(std::move(files), volume->getDisk(), root_path, part_dir);
}

Poco::Timestamp DataPartStorageOnDiskPacked::getFileLastModified(const String & file_name) const
{
    auto disk = volume->getDisk();
    if (isWrittenSeparately(file_name))
        return disk->getLastModified(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)));

    auto current_reader = reader.get();
    if (!current_reader)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Cannot get modification time for file {} because reader is not initialized", file_name);

    if (!current_reader->exists(file_name))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "File {} does not exist in packed storage", file_name);

    return disk->getLastModified(getRelativeDataPath());
}

bool DataPartStorageOnDiskPacked::existsFileImpl(const std::string & file_name) const
{
    /// Packed skip-index substreams live inside the per-part skp_idx.packed archive (which is
    /// itself a virtual file inside data.packed). The outer data.packed reader's index only
    /// knows about skp_idx.packed as a single blob, not about its inner virtual files — so we
    /// must consult the skip-indices overlay before falling through to the outer reader.
    if (looksLikePackedSkipIndexFile(file_name))
    {
        if (auto skip_reader = getSkipIndicesPackedReader(); skip_reader && skip_reader->exists(file_name))
            return true;
    }

    auto disk = volume->getDisk();
    if (isWrittenSeparately(file_name))
        return disk->existsFile(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)));

    /// The reader exists only for an existing archive, so probing the archive for every file it holds
    /// only costs a metadata lookup per column stream of a wide part.
    auto current_reader = reader.get();
    if (!current_reader)
        return false;

    return current_reader->exists(file_name);
}

size_t DataPartStorageOnDiskPacked::getFileSizeImpl(const String & file_name) const
{
    /// See existsFileImpl() for why we consult the skip-indices overlay first.
    if (looksLikePackedSkipIndexFile(file_name))
    {
        if (auto skip_reader = getSkipIndicesPackedReader(); skip_reader && skip_reader->exists(file_name))
            return skip_reader->getFileSize(file_name);
    }

    auto disk = volume->getDisk();
    if (isWrittenSeparately(file_name))
        return disk->getFileSize(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)));

    /// The archive itself is a physical file on disk; its size can be read directly
    /// without going through the packed index (which only knows individual file sizes).
    if (file_name == DATA_FILE_NAME)
        return disk->getFileSize(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(DATA_FILE_NAME)));

    /// The archive is not probed here, see existsFileImpl().
    auto current_reader = reader.get();
    if (!current_reader)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Cannot read file {} because reader is not initialized", file_name);

    return current_reader->getFileSize(file_name);
}

PackedFilesIO::FileOffset DataPartStorageOnDiskPacked::getFileOffsetAndSize(const std::string & file_name) const
{
    auto disk = volume->getDisk();

    if (file_name == DATA_FILE_NAME)
        return {0, disk->getFileSize(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(DATA_FILE_NAME)))};

    if (isWrittenSeparately(file_name))
        return {0, disk->getFileSize(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)))};

    /// The archive is not probed here, see existsFileImpl().
    auto current_reader = reader.get();
    if (!current_reader)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Cannot read file {} because reader is not initialized", file_name);

    return current_reader->getFileOffsetAndSize(file_name);
}

std::optional<UInt64> DataPartStorageOnDiskPacked::getPackedFileUncompressedSize(const std::string & file_name) const
{
    /// Consults only the skip-indices overlay index (seeded at write time or loaded lazily), so it
    /// stays usable while the part is being written, when the outer reader is not initialized yet.
    if (looksLikePackedSkipIndexFile(file_name))
        if (auto skip_reader = getSkipIndicesPackedReader(); skip_reader && skip_reader->exists(file_name))
            return skip_reader->getFileUncompressedSize(file_name);
    return {};
}

UInt32 DataPartStorageOnDiskPacked::getRefCount(const String & file_name) const
{
    if (isWrittenSeparately(file_name))
        return volume->getDisk()->getRefCount(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name)));

    return reader.get() ? volume->getDisk()->getRefCount(getRelativeDataPath()) : 0;
}

std::vector<std::string> DataPartStorageOnDiskPacked::getRemotePaths(const std::string & file_name) const
{
    std::string file_path = getRelativeDataPath();

    if (isWrittenSeparately(file_name))
        file_path = pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name));

    auto objects = volume->getDisk()->getStorageObjects(file_path);

    std::vector<std::string> remote_paths;
    remote_paths.reserve(objects.size());

    for (const auto & object : objects)
        remote_paths.push_back(object.remote_path);

    return remote_paths;
}

String DataPartStorageOnDiskPacked::getUniqueId() const
{
    auto disk = volume->getDisk();
    if (!disk->supportZeroCopyReplication())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Disk {} doesn't support zero-copy replication", disk->getName());

    return disk->getUniqueId(pathToGenericString(pathFromString(getRelativePath()) / DATA_FILE_NAME));
}

void DataPartStorageOnDiskPacked::prepareReadImpl(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    /// See existsFileImpl() for why we consult the skip-indices overlay first. The overlay's offsets
    /// are relative to skp_idx.packed, which is itself a virtual file inside data.packed rather
    /// than a standalone file on disk. So compose: get the virtual file's offset+size from the
    /// inner overlay, then sub-view the outer reader's bytes for skp_idx.packed (read through the
    /// outer reader at the part's current location).
    if (looksLikePackedSkipIndexFile(name))
    {
        if (auto skip_reader = getSkipIndicesPackedReader(); skip_reader && skip_reader->exists(name))
        {
            auto current_reader = reader.get();
            if (!current_reader)
                throw Exception(ErrorCodes::NOT_INITIALIZED,
                    "Cannot read packed skip-index file {} because outer reader is not initialized", name);

            auto inner = skip_reader->getFileOffsetAndSize(name);
            ReadPipeline::BufferCreator creator =
                [this, current_reader, file_name = name, inner](const StoredObject &, const ReadSettings & s, bool, bool)
                    -> std::unique_ptr<ReadBufferFromFileBase>
                {
                    auto outer_buf = current_reader->readFile(
                        volume->getDisk(), getRelativeDataPath(), String(SKIP_INDICES_PACKED_FILENAME), s, std::nullopt);
                    return std::make_unique<ReadBufferFromFileView>(std::move(outer_buf), file_name, inner.offset, inner.offset + inner.size);
                };
            pipeline.setSource(std::move(creator), StoredObjects{StoredObject{}}, settings);
            return;
        }
    }

    if (isWrittenSeparately(name))
    {
        volume->getDisk()->prepareRead(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(name)), settings, read_hint, pipeline);
        return;
    }

    auto current_reader = reader.get();
    if (!current_reader)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "Cannot read file, because reader is not initialized");

    /// Packed files are read via PackedFilesReader which handles archive offsets internally.
    /// Wrap it as a CustomSource so the pipeline can build it.
    pipeline.setSource(
        [this, current_reader, file_name = name, read_hint](const StoredObject &, const ReadSettings & read_settings, bool, bool)
            -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return current_reader->readFile(volume->getDisk(), getRelativeDataPath(), file_name, read_settings, read_hint);
        },
        StoredObjects{StoredObject(name, "", current_reader->getFileSize(name))},
        settings);
}

std::unique_ptr<ReadBufferFromFileBase> DataPartStorageOnDiskPacked::readFileIfExistsImpl(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    /// The base file-read overlay is disabled for packed storage (getArchiveReaderForFile returns
    /// nullptr), so this hook serves both the packed index substreams and the native part files.
    /// prepareReadImpl already routes skip-index substreams through the inner-archive composition,
    /// so build the read through it, matching the default readFileIfExists (existsFile + readFile).
    if (!existsFileImpl(name))
        return {};

    ReadPipeline pipeline;
    prepareReadImpl(name, settings, read_hint, pipeline);
    return pipeline.build();
}

void DataPartStorageOnDiskPacked::changeRootPath(const std::string & from_root, const std::string & to_root)
{
    DataPartStorageOnDiskBase::changeRootPath(from_root, to_root);
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageOnDiskPacked::writeFile(
    const String & name,
    size_t buf_size,
    WriteMode mode,
    const WriteSettings & settings)
{
    if (isWrittenSeparately(name))
    {
        auto file_path = pathFromString(root_path) / pathFromString(part_dir) / pathFromString(name);
        if (transaction)
            return transaction->writeFile(pathToGenericString(file_path), buf_size, mode, settings);

        return volume->getDisk()->writeFile(pathToGenericString(file_path), buf_size, mode, settings);
    }

    if (writer)
    {
        /// Rewrite an already written file as a disk does. For example, when a vertical merge writes no rows,
        /// the writers of different subcolumns of `Nested` create the file with their shared offsets each.
        if (mode == WriteMode::Rewrite)
            return writer->rewriteFile(name, settings);

        return writer->writeFile(name, settings);
    }

    throw Exception(ErrorCodes::NOT_INITIALIZED, "Cannot write file {} because writer is not initialized", name);
}

void DataPartStorageOnDiskPacked::createFile(const String & name)
{
    if (isWrittenSeparately(name))
    {
        /// Separately written files (e.g. txn_version.txt.tmp) live on disk next to data.packed, so
        /// delegate to the disk. This preserves the O_EXCL guard callers rely on: createFile throws
        /// if the file already exists (see VersionMetadataOnDisk::storeInfoToDataPartStorage).
        auto file_path = pathFromString(root_path) / pathFromString(part_dir) / pathFromString(name);
        if (transaction)
            transaction->createFile(pathToGenericString(file_path));
        else
            volume->getDisk()->createFile(pathToGenericString(file_path));
        return;
    }

    /// Files that belong inside data.packed are produced by the writer and have no empty-file
    /// placeholder to create; the only createFile caller always targets a separately written file.
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "DataPartStorageOnDiskPacked cannot create file {} inside the packed archive", name);
}

void DataPartStorageOnDiskPacked::moveFile(const String & from_name, const String & to_name)
{
    executeBinaryWriteOperation(from_name, to_name,
        [](auto & disk, const auto & from_path, const auto & to_path)
        {
            disk.moveFile(pathToGenericString(from_path), pathToGenericString(to_path));
        });
}

void DataPartStorageOnDiskPacked::replaceFile(const String & from_name, const String & to_name)
{
    executeBinaryWriteOperation(from_name, to_name,
        [](auto & disk, const auto & from_path, const auto & to_path)
        {
            disk.replaceFile(pathToGenericString(from_path), pathToGenericString(to_path));
        });
}

void DataPartStorageOnDiskPacked::removeFile(const String & name)
{
    executeUnaryWriteOperation(name,
        [](auto & disk, const auto & path)
        {
            disk.removeFile(pathToGenericString(path));
        });
}

void DataPartStorageOnDiskPacked::removeFileIfExists(const String & name)
{
    executeUnaryWriteOperation(name,
        [](auto & disk, const auto & path)
        {
            disk.removeFileIfExists(pathToGenericString(path));
        });
}

void DataPartStorageOnDiskPacked::removeRecursive()
{
    DataPartStorageOnDiskBase::removeRecursive();
    /// The reader caches the index of the data.packed inside this directory, which no longer exists.
    /// Drop it so that a part written into this same (reclaimed) directory afterwards starts from an
    /// empty archive instead of merging the removed archive's stale index in finalizeWriter. This is
    /// what makes reclaiming a leftover temporary directory safe for packed storage.
    reader.set(nullptr);
}

void DataPartStorageOnDiskPacked::removeSharedRecursive(bool keep_in_remote_fs)
{
    DataPartStorageOnDiskBase::removeSharedRecursive(keep_in_remote_fs);
    reader.set(nullptr);
}

void DataPartStorageOnDiskPacked::createHardLinkFrom(const IDataPartStorage &, const std::string &, const std::string &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DataPartStorageOnDiskPacked does not support creating hardlinks");
}

void DataPartStorageOnDiskPacked::copyFileFrom(const IDataPartStorage &, const std::string &, const std::string &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DataPartStorageOnDiskPacked does not support copying files");
}

void DataPartStorageOnDiskPacked::createProjection(const std::string & name)
{
    executeWriteOperation([&](auto & disk) { disk.createDirectory(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(name))); });
}

void DataPartStorageOnDiskPacked::beginTransaction()
{
    if (transaction || writer)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Uncommitted{}transaction already exists", has_shared_transaction ? " shared " : " ");

    transaction = volume->getDisk()->createTransaction();
    resetWriterFromTransaction();
}

void DataPartStorageOnDiskPacked::precommitTransaction()
{
    if (!transaction || (!writer && !is_precommitted))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no uncommitted transaction");

    if (!is_precommitted)
    {
        finalizeWriter();
        is_precommitted = true;
    }
}

void DataPartStorageOnDiskPacked::commitTransaction()
{
    if (!transaction || (!writer && !is_precommitted))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no uncommitted transaction");

    if (has_shared_transaction)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot commit shared transaction");

    if (!is_precommitted)
    {
        finalizeWriter();
        is_precommitted = true;
    }

    transaction->commit();

    /// Reset the transaction before loading the reader: it is already committed, so if loading the reader throws,
    /// `undoTransaction` must not run and remove the blobs of the committed part.
    transaction.reset();
    is_precommitted = false;

    if (!reader.get())
        reader.set(std::make_unique<const PackedFilesReader>(volume->getDisk(), getRelativeDataPath(), getReadSettings()));
}

void DataPartStorageOnDiskPacked::undoTransaction()
{
    if (!transaction || (!writer && !is_precommitted))
        return;

    if (has_shared_transaction)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot undo shared transaction");

    transaction->undo();
    transaction.reset();
    /// Release the writer as the commit paths do; otherwise beginTransaction's `transaction || writer`
    /// guard would reject the next transaction on this same live storage after a non-precommitted undo.
    writer.reset();
    temporary_data_for_transaction.reset();
    is_precommitted = false;
}

void DataPartStorageOnDiskPacked::checkpointTransaction()
{
    auto temporary_data = temporary_data_for_transaction;
    commitTransaction();
    beginTransaction();

    if (temporary_data)
    {
        temporary_data_for_transaction = std::move(temporary_data);
        setTemporaryDataToWriter();
    }
}

void DataPartStorageOnDiskPacked::setTemporaryDataForTransaction(const TemporaryDataOnDiskScopePtr & tmp_data, size_t max_bytes_in_memory)
{
    if (!writer)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set temporary data for {}: there is no active transaction", getRelativePath());

    if (!tmp_data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary data storage for packed part {} is not provided", getRelativePath());

    /// The files of a part are mostly compressed already, so they are not compressed again.
    /// The writer moves the data to one temporary file and counts the moves in `ExternalPackedPartWriterWritePart`.
    auto scope = tmp_data->childScope(
        {
            .current_metric = CurrentMetrics::TemporaryFilesForPackedParts,
            .bytes_compressed = ProfileEvents::ExternalPackedPartWriterCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalPackedPartWriterUncompressedBytes,
            .spilled_to_disk_operator = "packed_part_writer",
        },
        /*buffer_size_=*/ 0,
        /*compression_codec_=*/ "NONE");

    temporary_data_for_transaction = TemporaryDataForTransaction{std::move(scope), max_bytes_in_memory};
    setTemporaryDataToWriter();
}

#if CLICKHOUSE_CLOUD
TransactionCommitOutcomeVariant DataPartStorageOnDiskPacked::tryCommitTransaction(const TransactionCommitOptionsVariant & options)
{
    if (!transaction || (!writer && !is_precommitted))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no uncommitted transaction");

    if (has_shared_transaction)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot commit shared transaction");

    if (!is_precommitted)
    {
        finalizeWriter();
        is_precommitted = true;
    }

    auto result = transaction->tryCommit(options);

    if (!mayRetryCommit(options, result))
    {
        /// Reset the transaction before loading the reader, see `commitTransaction`.
        transaction.reset();
        is_precommitted = false;

        if (!reader.get() && isSuccessfulOutcome(result))
            reader.set(std::make_unique<const PackedFilesReader>(volume->getDisk(), getRelativeDataPath(), getReadSettings()));
    }

    return result;
}

#endif

String DataPartStorageOnDiskPacked::getRelativeDataPath() const
{
    return pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(DATA_FILE_NAME));
}

bool DataPartStorageOnDiskPacked::isWrittenSeparately(const String & file_name) const
{
    if (files_written_separately.contains(file_name))
        return true;

    auto path = pathFromString(file_name);
    return path.extension() == ".proj"
        || path.extension() == ".tmp_proj"
        || (path.extension() == ".tmp" && files_written_separately.contains(pathToGenericString(path.stem())));
}

bool DataPartStorageOnDiskPacked::anyArchivedFileRequestedForCopy(const NameSet & files_to_copy_instead_of_hardlinks) const
{
    /// Hardlinking data.packed shares every file it contains between the source and the clone. Callers
    /// list files in files_to_copy_instead_of_hardlinks precisely to give the clone a fresh blob for
    /// those files (a mutation copies checksums.txt, FILE_FOR_REFERENCES_CHECK, so the source and the
    /// mutated part do not share the same zero-copy lock path and local reference count). If any such
    /// file is stored inside the archive rather than separately, the archive itself has to be copied,
    /// not hardlinked, or that request is silently defeated. isWrittenSeparately(DATA_FILE_NAME) is
    /// false, so this also covers a direct request to copy data.packed.
    for (const auto & file : files_to_copy_instead_of_hardlinks)
        if (!isWrittenSeparately(file))
            return true;
    return false;
}

bool DataPartStorageOnDiskPacked::cloneCopiesWholeArchive(const ClonePartParams & params) const
{
    return params.metadata_version_to_write.has_value()
        || (!params.keep_metadata_version && !params.ignore_metadata_version_instead_of_rewrite)
        || anyArchivedFileRequestedForCopy(params.files_to_copy_instead_of_hardlinks);
}

void DataPartStorageOnDiskPacked::copyInvalidatedSystemColumnsFile(
    DataPartStorageOnDiskPacked & dest_storage, const ReadSettings & read_settings, const WriteSettings & write_settings) const
{
    auto src_disk = volume->getDisk();
    const String src_path = pathToGenericString(pathFromString(getRelativePath()) / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME);
    if (!src_disk->existsFile(src_path))
        return;

    auto read_buf = src_disk->readFile(src_path, read_settings);
    auto write_buf = dest_storage.writeFile(
        IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
    copyData(*read_buf, *write_buf);
    write_buf->finalize();
}

void DataPartStorageOnDiskPacked::createIgnoreMetadataVersionFileIfNeeded(
    DataPartStorageOnDiskPacked & dest_storage, const ClonePartParams & params) const
{
    /// The clone has its own version, or a rewritten archive without any.
    if (params.metadata_version_to_write.has_value()
        || (!params.keep_metadata_version && !params.ignore_metadata_version_instead_of_rewrite))
        return;

    /// A clone that keeps the version of a part must also keep the fact that this version is ignored.
    auto current_reader = reader.get();
    const bool ignore_version = params.keep_metadata_version
        ? existsFile(IMergeTreeDataPart::IGNORE_METADATA_VERSION_FILE_NAME)
        : current_reader && current_reader->exists(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME);

    if (ignore_version)
        dest_storage.createFile(IMergeTreeDataPart::IGNORE_METADATA_VERSION_FILE_NAME);
}

DataPartStoragePtr DataPartStorageOnDiskPacked::getProjectionToFreeze(const std::string & name, const ClonePartParams & params) const
{
    const bool reads_archive = params.copy_instead_of_hardlink || cloneCopiesWholeArchive(params);
    return std::make_shared<DataPartStorageOnDiskPacked>(
        volume, pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)), name, getReadSettings(), /*initialize_=*/ reads_archive);
}

void DataPartStorageOnDiskPacked::resetReader(const ReadSettings & read_settings)
{
    /// The reader caches only the archive index, which is path-independent: a rename or move does
    /// not change the offsets inside data.packed, and reads resolve the archive's current location
    /// through readFile. So there is nothing to refresh on relocation, and the skip-indices
    /// overlay (also path-independent) does not need dropping either. Only load the reader once,
    /// when it has not been initialized yet.
    if (reader.get())
        return;

    auto data_path = getRelativeDataPath();
    if (volume->getDisk()->existsFile(data_path))
        reader.set(std::make_unique<const PackedFilesReader>(volume->getDisk(), data_path, read_settings));
}

std::shared_ptr<const PackedFilesReader> DataPartStorageOnDiskPacked::getSkipIndicesPackedReader() const
{
    {
        std::lock_guard lock(skip_indices_packed_mutex);
        if (skip_indices_packed_probed)
            return skip_indices_packed_reader;
    }

    auto component_guard = Coordination::setCurrentComponent("DataPartStorageOnDiskPacked::getSkipIndicesPackedReader");

    /// skp_idx.packed is a virtual file inside data.packed on packed-part storage; the base-class
    /// disk->existsFile probe would always miss it. Route through the outer reader.
    auto current_reader = reader.get();
    if (current_reader && current_reader->exists(String(SKIP_INDICES_PACKED_FILENAME)))
    {
        /// On shared storage another replica may delete or relocate data.packed between the check
        /// above and the read below, so the read fails with a "no such key" error. Expect404ResponseScope
        /// keeps that 404 from being logged or counted as a DiskS3NoSuchKeyError (which fails stress
        /// tests); catching alone is not enough. If data.packed is still present it is a genuine read
        /// error -> rethrow. Otherwise it was removed or moved: do NOT cache a miss (leave probed
        /// unset), so the next access re-probes -- after a relocation the outer reader reads
        /// data.packed at its current path and the overlay must not be lost.
        ///
        /// Resolve the path once and reuse it for both the read and the existence recheck: a
        /// concurrent rename can change getRelativeDataPath() in between, and rechecking a different
        /// path could find the relocated archive and spuriously rethrow the old-path 404.
        Expect404ResponseScope scope;
        const String data_path = getRelativeDataPath();
        try
        {
            auto inner_archive_buf = current_reader->readFile(
                volume->getDisk(), data_path, String(SKIP_INDICES_PACKED_FILENAME), getReadSettings(), std::nullopt);
            auto index = readSkipIndicesPackedIndex(*inner_archive_buf, data_path + "/" + String(SKIP_INDICES_PACKED_FILENAME));
            {
                std::lock_guard lock(skip_indices_packed_mutex);
                skip_indices_packed_unsupported = !index;
            }
            seedSkipIndicesPackedReader(index ? *index : PackedFilesIO::Index{});
        }
        catch (const Exception &)
        {
            if (volume->getDisk()->existsFile(data_path))
                throw;
        }
    }
    else
    {
        std::lock_guard lock(skip_indices_packed_mutex);
        skip_indices_packed_probed = true;
    }

    std::lock_guard lock(skip_indices_packed_mutex);
    return skip_indices_packed_reader;
}

void DataPartStorageOnDiskPacked::resetWriterFromTransaction()
{
    writer.emplace();
    is_precommitted = false;
}

namespace
{

/// Temporary file for the data that PackedFilesWriter moves out of memory, in the temporary data of the server.
class PackedFilesTemporaryFile final : public IPackedFilesTemporaryFile
{
public:
    explicit PackedFilesTemporaryFile(const TemporaryDataOnDiskScopePtr & tmp_data)
        : buffer(tmp_data)
    {
    }

    size_t startRange() override { return buffer.startNewBlock(); }
    void write(const char * data, size_t size) override { buffer.write(data, size); }
    void finishWriting() override { buffer.finishWriting(); }
    std::unique_ptr<ReadBuffer> readRange(size_t position) override { return buffer.readFromPosition(position); }

private:
    TemporaryDataBuffer buffer;
};

}

void DataPartStorageOnDiskPacked::setTemporaryDataToWriter()
{
    chassert(writer && temporary_data_for_transaction);
    writer->setSpillSettings({
        .create_temporary_file = [tmp_data = temporary_data_for_transaction->tmp_data]
        {
            return std::make_unique<PackedFilesTemporaryFile>(tmp_data);
        },
        .max_bytes_in_memory = temporary_data_for_transaction->max_bytes_in_memory,
    });
}

void DataPartStorageOnDiskPacked::finalizeWriter()
{
    chassert(writer);

    /// Data is unchanged.
    if (!writer->hasModifiedFiles())
    {
        writer.reset();
        temporary_data_for_transaction.reset();
        return;
    }

    PackedFilesIO::Index old_index;
    bool file_is_rewriten = false;

    if (auto current_reader = reader.get())
    {
        old_index = current_reader->getIndex();
        file_is_rewriten = !old_index.empty();
        writer->applyMetadataChanges(old_index);

        /// Merge old data with changes from writer.
        for (const auto & [name, _] : old_index)
        {
            /// File is modified, will rewrite it.
            if (writer->isWritten(name))
                continue;

            auto in = current_reader->readFile(volume->getDisk(), getRelativeDataPath(), name, {}, {});
            auto out = writer->writeFile(name);

            copyData(*in, *out);
            out->finalize();
        }
    }
    else
    {
        writer->applyMetadataChanges(old_index);
    }

    /// If the archive already exists, write to a temporary file and replace it,
    /// to avoid modification of hardlinked files.
    const String archive_path = file_is_rewriten ? getRelativeDataPath() + ".tmp" : getRelativeDataPath();

    /// Validate the metadata changes and calculate the index before the destination file is
    /// opened: on a disk without a real transaction `writeFile` truncates the destination right
    /// away, so a throwing preparation would leave a truncated archive behind.
    auto plan = writer->prepareFinalize(preferred_file_order, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);
    /// Built before the archive is written, so that publishing it below cannot fail.
    MultiVersion<PackedFilesReader> new_reader(std::make_unique<const PackedFilesReader>(plan.index));

    /// The writer keeps the part in memory (or in a temporary file), so stream the archive directly into the
    /// destination file: serializing it into a string first would hold a second copy of the part.
    auto buf = transaction->writeFile(
        archive_path, DBMS_DEFAULT_BUFFER_SIZE,
        WriteMode::Rewrite, writer->getWriteSettings());

    writer->finalize(*buf, plan);

    buf->finalize();
    if (plan.need_sync)
        buf->sync();

    if (file_is_rewriten)
        transaction->replaceFile(archive_path, getRelativeDataPath());

    reader = std::move(new_reader);
    /// Removes the temporary file of the writer.
    writer.reset();
    temporary_data_for_transaction.reset();
}

template <typename Op>
void DataPartStorageOnDiskPacked::executeUnaryWriteOperation(const String & file_name, Op && op)
{
    if (isWrittenSeparately(file_name))
    {
        executeWriteOperation([&](auto & disk)
        {
            op(disk, pathFromString(root_path) / pathFromString(part_dir) / pathFromString(file_name));
        });
        return;
    }

    if (writer)
    {
        op(*writer, file_name);
        return;
    }

    throw Exception(ErrorCodes::NOT_INITIALIZED,
        "Cannot modify file {} because writer is not initialized", file_name);
}

template <typename Op>
void DataPartStorageOnDiskPacked::executeBinaryWriteOperation(const String & from_name, const String & to_name, Op && op)
{
    bool is_from_separate = isWrittenSeparately(from_name);
    bool is_to_separate = isWrittenSeparately(to_name);

    if (is_from_separate && is_to_separate)
    {
        auto relative_path = pathFromString(root_path) / pathFromString(part_dir);
        executeWriteOperation([&](auto & disk)
        {
            op(disk, relative_path / from_name, relative_path / to_name);
        });
        return;
    }

    if (is_from_separate || is_to_separate)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot modify files {} and {}, because one of them is written separately and one is not",
            from_name, to_name);
    }

    if (writer)
    {
        op(*writer, from_name, to_name);
        return;
    }

    throw Exception(ErrorCodes::NOT_INITIALIZED,
        "Cannot modify files {} and {} because writer is not initialized", from_name, to_name);
}

NameSet DataPartStorageOnDiskPacked::getActualFileNamesOnDisk(const NameSet & file_names) const
{
    NameSet actual_file_names;
    for (const auto & name : file_names)
    {
        if (isWrittenSeparately(name))
            actual_file_names.insert(name);
        else
            actual_file_names.insert(DATA_FILE_NAME);
    }

    return actual_file_names;
}

String DataPartStorageOnDiskPacked::getActualFileNameOnDisk(const String & file_name) const
{
    if (isWrittenSeparately(file_name))
        return file_name;
    else
        return DATA_FILE_NAME;
}

MutableDataPartStoragePtr DataPartStorageOnDiskPacked::freeze(
    const std::string & to,
    const std::string & dir_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::function<void(const DiskPtr &)> save_metadata_callback,
    const ClonePartParams & params) const
{
    auto disk = volume->getDisk();
    auto src_disk = volume->getDisk();

    auto single_disk_volume = std::make_shared<SingleDiskVolume>(disk->getName(), disk, 0);

    std::shared_ptr<DataPartStorageOnDiskPacked> dest_storage;

    bool to_detached = dir_path.starts_with(pathToGenericString(fs::path(MergeTreeData::DETACHED_DIR_NAME) / ""));
    if (params.external_transaction)
    {
        dest_storage = std::shared_ptr<DataPartStorageOnDiskPacked>(new DataPartStorageOnDiskPacked(single_disk_volume, to, dir_path, params.external_transaction, read_settings));
        params.external_transaction->createDirectories(dest_storage->getRelativePath());
    }
    else
    {
        dest_storage = std::make_shared<DataPartStorageOnDiskPacked>(single_disk_volume, to, dir_path, read_settings, !to_detached);
        disk->createDirectories(dest_storage->getRelativePath());
    }


    bool need_commit = false;
    bool archive_is_hardlinked = false;
    if (!to_detached && (params.copy_instead_of_hardlink || cloneCopiesWholeArchive(params)))
    {
        if (!dest_storage->transaction)
        {
            dest_storage->beginTransaction();
            need_commit = true;
        }

        /// The files are rewritten into a new archive, so its writer buffers the whole part.
        if (params.max_bytes_to_buffer_for_packed_part)
            dest_storage->setTemporaryDataForTransaction(params.temporary_data, params.max_bytes_to_buffer_for_packed_part);

        /// This branch rewrites `data.packed`, so its contents need an fsync too. `sync` only sets a
        /// deferred `need_sync` flag, so unlike the directory walk this gate has no
        /// `external_transaction` exclusion: it must also cover a projection archive.
        const bool fsync_content = params.fsync_part_directory && !disk->isRemote();

        auto current_reader = reader.get();
        auto files = current_reader->getFileNames();
        bool metadata_version_emitted = false;
        for (const auto & file : files)
        {
            if (file == IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
            {
                /// An explicit version override takes precedence over both keeping and dropping the
                /// original, and must be honored regardless of keep_metadata_version (a caller that
                /// relies on freeze to persist the destination version passes it with
                /// keep_metadata_version = false).
                if (params.metadata_version_to_write.has_value())
                {
                    auto write_buf = dest_storage->writeFile(file, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
                    writeIntText(*params.metadata_version_to_write, *write_buf);
                    write_buf->finalize();
                    metadata_version_emitted = true;
                    continue;
                }

                /// No override: drop the version only when the caller does not want to keep it;
                /// otherwise copy the original through the generic path below.
                if (!params.keep_metadata_version)
                    continue;
            }

            auto read_buf = current_reader->readFile(volume->getDisk(), getRelativeDataPath(), file, read_settings, {});
            auto write_buf = dest_storage->writeFile(file, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
            copyData(*read_buf, *write_buf);
            write_buf->finalize();
            if (fsync_content)
                write_buf->sync();
        }

        /// A caller that relies on freeze to persist the destination metadata version passes
        /// metadata_version_to_write with keep_metadata_version = false. An old source part may have no
        /// metadata_version.txt in its archive at all (loadPartAndFixMetadataImpl treats that as the
        /// "very old part" case), so the loop above never reached the override branch. Create the file
        /// here so the requested version is persisted regardless of whether the source archive had one.
        if (params.metadata_version_to_write.has_value() && !metadata_version_emitted)
        {
            auto write_buf = dest_storage->writeFile(
                IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
            writeIntText(*params.metadata_version_to_write, *write_buf);
            write_buf->finalize();
        }
    }
    else if (disk->existsFile(getRelativeDataPath()))
    {
        /// Decide copy-vs-hardlink before transaction-vs-direct (mirrors the generic Backup path). A
        /// detached clone of a zero-copy part sets copy_instead_of_hardlink so the detached part gets an
        /// independent blob; the zero-copy bookkeeping then does not record hardlinks. Hardlinking
        /// data.packed here (detached clones always arrive with an external transaction) would leave the
        /// detached clone sharing an untracked blob that removing the source can delete. Honor the copy
        /// request even inside an external transaction. anyArchivedFileRequestedForCopy covers a caller
        /// that lists an archived file in files_to_copy_instead_of_hardlinks to get a fresh blob.
        if (params.copy_instead_of_hardlink || anyArchivedFileRequestedForCopy(params.files_to_copy_instead_of_hardlinks))
        {
            if (params.external_transaction)
                params.external_transaction->copyFile(getRelativeDataPath(), dest_storage->getRelativeDataPath(), read_settings, write_settings);
            else
                disk->copyFile(getRelativeDataPath(), *disk, dest_storage->getRelativeDataPath(), read_settings);
        }
        else
        {
            if (params.external_transaction)
                params.external_transaction->createHardLink(getRelativeDataPath(), dest_storage->getRelativeDataPath());
            else
                disk->createHardLink(getRelativeDataPath(), dest_storage->getRelativeDataPath());
            archive_is_hardlinked = true;
        }
    }

    /// invalidated_system_columns.txt is written separately, next to data.packed, so neither the
    /// archive rewrite nor the data.packed hardlink/copy above carries it. Copy it from the source
    /// explicitly - the Full storage freeze inherits it by hardlinking every file of the part - so
    /// a frozen or detached clone of an adopted part does not resurrect the disclaimed physically
    /// stored _block_number/_block_offset values. A non-empty set from the caller rewrites the file
    /// below, so the copy matters only when the caller has nothing of its own to write.
    if (params.invalidated_columns_to_write.empty())
        copyInvalidatedSystemColumnsFile(*dest_storage, read_settings, write_settings);

    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*dest_storage, "", params.invalidated_columns_to_write, write_settings);
    createIgnoreMetadataVersionFileIfNeeded(*dest_storage, params);

    std::vector<std::string> all_files;
    src_disk->listFiles(getRelativePath(), all_files);
    for (const auto & file : all_files)
    {
         if (src_disk->existsDirectory(pathToGenericString(pathFromString(getRelativePath()) / pathFromString(file))))
         {
             auto params_copy = params;
             params_copy.external_transaction = dest_storage->transaction;
             /// Only the version of the part itself is ignored: a projection keeps its own, as in Full storage.
             if (params_copy.ignore_metadata_version_instead_of_rewrite)
                 params_copy.keep_metadata_version = true;
             auto projection_storage = getProjectionToFreeze(file, params_copy);
             /// Only clear the flag when nothing else suppresses the nested directory walk: under an
             /// external transaction that walk is already skipped, and there the flag still fsyncs a
             /// rewritten projection archive's contents.
             if (!params_copy.external_transaction)
                 params_copy.fsync_part_directory = false;
             projection_storage->freeze(dest_storage->getRelativePath(), file, read_settings, write_settings, save_metadata_callback, params_copy);
         }
    }

    if (need_commit)
        dest_storage->commitTransaction();
    else if (dest_storage->writer)
        dest_storage->finalizeWriter();

    if (!params.external_transaction && !to_detached)
    {
        /// The hardlinked archive has the same index. Reading it again would cost a request to the object storage,
        /// and would fail the whole FREEZE if the blob is lost. The storage of a projection that is only hardlinked
        /// has no index, and its clone does not need one: the result of the nested call is not used.
        if (!archive_is_hardlinked)
            dest_storage->resetReader(getReadSettings());
        else if (auto current_reader = reader.get())
            dest_storage->reader.set(std::make_unique<const PackedFilesReader>(current_reader->getIndex()));
    }

    if (save_metadata_callback)
        save_metadata_callback(disk);

    /// Make the clone durable before the caller commits the covering part, same as the Full-storage
    /// override (the hardlink/copy above fsyncs nothing). Runs once for the whole subtree here.
    if (params.fsync_part_directory && !params.external_transaction && !disk->isRemote())
        fsyncFrozenCloneTree(*disk, pathToGenericString(pathFromString(to) / pathFromString(dir_path)));

    return dest_storage;
}

MutableDataPartStoragePtr DataPartStorageOnDiskPacked::freezeRemote(
    const std::string & to,
    const std::string & dir_path,
    const DiskPtr & dst_disk,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::function<void(const DiskPtr &)> save_metadata_callback,
    const ClonePartParams & params) const
{
    auto src_disk = volume->getDisk();

    auto single_disk_volume = std::make_shared<SingleDiskVolume>(dst_disk->getName(), dst_disk, 0);

    std::shared_ptr<DataPartStorageOnDiskPacked> dest_storage;

    bool to_detached = dir_path.starts_with(pathToGenericString(fs::path(MergeTreeData::DETACHED_DIR_NAME) / ""));
    if (params.external_transaction)
    {
        dest_storage = std::shared_ptr<DataPartStorageOnDiskPacked>(new DataPartStorageOnDiskPacked(single_disk_volume, to, dir_path, params.external_transaction, read_settings));
        params.external_transaction->createDirectories(dest_storage->getRelativePath());
    }
    else
    {
        dest_storage = std::make_shared<DataPartStorageOnDiskPacked>(single_disk_volume, to, dir_path, read_settings, !to_detached);
        dst_disk->createDirectories(dest_storage->getRelativePath());
    }

    bool need_commit = false;
    if (!to_detached && (params.copy_instead_of_hardlink || cloneCopiesWholeArchive(params)))
    {
        if (!dest_storage->transaction)
        {
            dest_storage->beginTransaction();
            need_commit = true;
        }

        /// The files are rewritten into a new archive, so its writer buffers the whole part.
        if (params.max_bytes_to_buffer_for_packed_part)
            dest_storage->setTemporaryDataForTransaction(params.temporary_data, params.max_bytes_to_buffer_for_packed_part);

        auto current_reader = reader.get();
        auto files = current_reader->getFileNames();
        std::vector<std::string> all_files;
        src_disk->listFiles(getRelativePath(), all_files);
        bool metadata_version_emitted = false;
        for (const auto & file : files)
        {
            if (file == IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
            {
                /// An explicit version override takes precedence over both keeping and dropping the
                /// original, and must be honored regardless of keep_metadata_version (a caller that
                /// relies on freeze to persist the destination version passes it with
                /// keep_metadata_version = false).
                if (params.metadata_version_to_write.has_value())
                {
                    auto write_buf = dest_storage->writeFile(file, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
                    writeIntText(*params.metadata_version_to_write, *write_buf);
                    write_buf->finalize();
                    metadata_version_emitted = true;
                    continue;
                }

                /// No override: drop the version only when the caller does not want to keep it;
                /// otherwise copy the original through the generic path below.
                if (!params.keep_metadata_version)
                    continue;
            }

            auto read_buf = current_reader->readFile(volume->getDisk(), getRelativeDataPath(), file, read_settings, {});
            auto write_buf = dest_storage->writeFile(file, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
            copyData(*read_buf, *write_buf);
            write_buf->finalize();
        }

        /// A caller that relies on freeze to persist the destination metadata version passes
        /// metadata_version_to_write with keep_metadata_version = false. An old source part may have no
        /// metadata_version.txt in its archive at all (loadPartAndFixMetadataImpl treats that as the
        /// "very old part" case), so the loop above never reached the override branch. Create the file
        /// here so the requested version is persisted regardless of whether the source archive had one.
        if (params.metadata_version_to_write.has_value() && !metadata_version_emitted)
        {
            auto write_buf = dest_storage->writeFile(
                IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
            writeIntText(*params.metadata_version_to_write, *write_buf);
            write_buf->finalize();
        }
    }
    else if (src_disk->existsFile(getRelativeDataPath()))
    {
        if (params.external_transaction)
        {
            if (dst_disk->getDataSourceDescription() == src_disk->getDataSourceDescription() && dst_disk->getMetadataStorage().get() == src_disk->getMetadataStorage().get())
            {
                params.external_transaction->copyFile(getRelativeDataPath(), dest_storage->getRelativeDataPath(), read_settings, write_settings);
            }
            else
            {
                /// Transactions doesn't support copy between different metadata storages, so doing it manually
                auto write_buf = dest_storage->transaction->writeFile(dest_storage->getRelativeDataPath(), DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
                auto read_buf = src_disk->readFile(getRelativeDataPath(), read_settings);
                copyData(*read_buf, *write_buf);
                write_buf->finalize();
            }
        }
        else
        {
            src_disk->copyFile(getRelativeDataPath(), *dst_disk, dest_storage->getRelativeDataPath(), read_settings, write_settings);
        }
    }

    /// invalidated_system_columns.txt is written separately, next to data.packed, so neither the
    /// archive rewrite nor the data.packed hardlink/copy above carries it. Copy it from the source
    /// explicitly - the Full storage freeze inherits it by hardlinking every file of the part - so
    /// a frozen or detached clone of an adopted part does not resurrect the disclaimed physically
    /// stored _block_number/_block_offset values. A non-empty set from the caller rewrites the file
    /// below, so the copy matters only when the caller has nothing of its own to write.
    if (params.invalidated_columns_to_write.empty())
        copyInvalidatedSystemColumnsFile(*dest_storage, read_settings, write_settings);

    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*dest_storage, "", params.invalidated_columns_to_write, write_settings);
    createIgnoreMetadataVersionFileIfNeeded(*dest_storage, params);

    std::vector<std::string> all_files;
    src_disk->listFiles(getRelativePath(), all_files);
    for (const auto & file : all_files)
    {
         if (src_disk->existsDirectory(pathToGenericString(pathFromString(getRelativePath()) / pathFromString(file))))
         {
             auto params_copy = params;
             params_copy.external_transaction = dest_storage->transaction;
             /// Only the version of the part itself is ignored: a projection keeps its own, as in Full storage.
             if (params_copy.ignore_metadata_version_instead_of_rewrite)
                 params_copy.keep_metadata_version = true;
             auto projection_storage = getProjectionToFreeze(file, params_copy);
             projection_storage->freezeRemote(dest_storage->getRelativePath(), file, dst_disk, read_settings, write_settings, save_metadata_callback, params_copy);
         }
    }

    if (need_commit)
        dest_storage->commitTransaction();
    else if (dest_storage->writer)
        dest_storage->finalizeWriter();

    if (!params.external_transaction)
        dest_storage->resetReader(getReadSettings());

    if (save_metadata_callback)
        save_metadata_callback(dst_disk);

    return dest_storage;
}

#if CLICKHOUSE_CLOUD
void DataPartStorageOnDiskPacked::serializeAuxiliaryInfo(WriteBuffer & out) const
{
    auto current_reader = reader.get();
    if (!current_reader)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Cannot serialize part header because reader is not initialized");

    out << "part header: \n";
    PackedFilesWriter::writePackedIndex(out, current_reader->getIndex(), PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);
    out << "\n";
}

void DataPartStorageOnDiskPacked::deserializeAuxiliaryInfo(ReadBuffer & in)
{
    if (reader.get())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Reader is already initialized");

    in >> "part header: \n";
    auto index = PackedFilesReader::readIndex(in);
    reader.set(std::make_unique<const PackedFilesReader>(index));
    in >> "\n";
}
#endif

}
