#include <IO/CompressionMethod.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Storages/ObjectStorage/StorageObjectStorageSink.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Formats/FormatFactory.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/FullyQualifiedObjectPath.h>
#include <Common/isValidUTF8.h>
#include <Core/Settings.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/SizeSplittingSink.h>
#include <base/defines.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsSnappyMode snappy_mode;
}

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_TEXT;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{
    void validateKey(const String & str)
    {
        /// See:
        /// - https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
        /// - https://cloud.ibm.com/apidocs/cos/cos-compatibility#putobject

        if (str.empty() || str.size() > 1024)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect key length (not empty, max 1023 characters), got: {}", str.size());

        if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(str.data()), str.size()))
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Incorrect non-UTF8 sequence in key");

        PartitionedSink::validatePartitionKey(str, true);
    }

    void validateNamespace(const String & str, StorageObjectStorageConfigurationPtr configuration)
    {
        configuration->validateNamespace(str);

        if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(str.data()), str.size()))
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Incorrect non-UTF8 sequence in bucket name");

        PartitionedSink::validatePartitionKey(str, false);
    }
}

static std::unique_ptr<WriteBuffer> openObjectForWrite(
    const String & path, const ObjectStoragePtr & object_storage, const ContextPtr & context, bool fail_if_exists)
{
    auto write_settings = context->getWriteSettings();
    /// `HDFS` rejects conditional writes, so it keeps writing unconditionally.
    if (fail_if_exists && object_storage->getType() != ObjectStorageType::HDFS)
    {
        write_settings.object_storage_write_if_none_match = "*";
        write_settings.object_storage_write_if_none_match_best_effort = true;
    }

    return object_storage->writeObject(
        StoredObject(path), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
}

SinkPtr createSplitObjectSink(
    size_t limit, const ObjectStoragePtr & storage, const StorageObjectStorageConfigurationPtr & configuration,
    const StorageObjectStorageQuerySettings & settings, const std::optional<FormatSettings> & format_settings,
    const SharedHeader & header, const ContextPtr & context, const PartitionedWriteAccessCheck & write_access_check)
{
    if (configuration->partition_strategy)
        validateNamespace(configuration->getNamespace(), configuration);
    auto open_file = [storage, configuration, settings, context, write_access_check](const String & key) -> SplitFileOutput::File
    {
        validateKey(key);
        if (storage->getType() == ObjectStorageType::S3 && !configuration->supportsFullyQualifiedPaths() && trySplitFullyQualifiedObjectPath(key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The key {} refers to another bucket, which is not allowed", key);
        /// A grant on the template or the first key need not cover the next key. Check before probing it.
        if (write_access_check)
            write_access_check(context, configuration->getURIForAccessCheck(key));

        if (!settings.truncate_on_insert && storage->exists(StoredObject(key)))
        {
            if (settings.create_new_file_on_insert)
                return {};
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Object in bucket {} with key {} already exists", configuration->getNamespace(), key);
        }
        return {openObjectForWrite(key, storage, context, settings.create_new_file_on_insert && !settings.truncate_on_insert)};
    };
    const auto path = configuration->getRawPath().path;
    const auto compression = chooseCompressionMethod(path, configuration->compression_method);
    return SplitFileOutput{limit, configuration->format, compression, format_settings, context, std::move(open_file)}
        .createSink(header, path, configuration->partition_strategy);
}

StorageObjectStorageSink::StorageObjectStorageSink(
    const std::string & path_,
    ObjectStoragePtr object_storage,
    const std::optional<FormatSettings> & format_settings_,
    SharedHeader sample_block_,
    ContextPtr context,
    const String & format,
    const String & compression_method,
    FormatFilterInfoPtr format_filter_info,
    bool fail_if_exists)
    : SinkToStorage(sample_block_)
    , path(path_)
    , sample_block(sample_block_)
{
    const auto & settings = context->getSettingsRef();
    const auto chosen_compression_method = chooseCompressionMethod(path, compression_method);

    auto buffer = openObjectForWrite(path, object_storage, context, fail_if_exists);

    write_buf = wrapWriteBufferWithCompressionMethod(
        std::move(buffer),
        chosen_compression_method,
        static_cast<int>(settings[Setting::output_format_compression_level]),
        static_cast<int>(settings[Setting::output_format_compression_zstd_window_log]),
        settings[Setting::snappy_mode],
        DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
        settings[Setting::max_generic_compression_threads]);

    writer = FormatFactory::instance().getOutputFormatParallelIfPossible(
        format, *write_buf, *sample_block, context, format_settings_, std::move(format_filter_info));
}

void StorageObjectStorageSink::consume(Chunk & chunk)
{
    if (isCancelled())
        return;
    writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
}

void StorageObjectStorageSink::onFinish()
{
    if (isCancelled())
        return;

    finalizeBuffers();
    releaseBuffers();
}

void StorageObjectStorageSink::finalizeBuffers()
{
    if (!writer)
        return;

    try
    {
        writer->flush();
        writer->finalize();
    }
    catch (...)
    {
        /// Stop ParallelFormattingOutputFormat correctly.
        cancelBuffers();
        releaseBuffers();
        throw;
    }

    write_buf->finalize();
    result_file_size = write_buf->count();
}

void StorageObjectStorageSink::releaseBuffers()
{
    writer.reset();
    write_buf.reset();
}

void StorageObjectStorageSink::cancelBuffers()
{
    if (writer)
        writer->cancel();
    if (write_buf)
        write_buf->cancel();
}

size_t StorageObjectStorageSink::getFileSize() const
{
    if (!result_file_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sink must be finalized before requesting result file size");
    return *result_file_size;
}

PartitionedStorageObjectStorageSink::PartitionedStorageObjectStorageSink(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    std::optional<FormatSettings> format_settings_,
    SharedHeader sample_block_,
    ContextPtr context_,
    PartitionedWriteAccessCheck write_access_check_)
    : PartitionedSink(configuration_->partition_strategy, context_, sample_block_)
    , object_storage(object_storage_)
    , configuration(configuration_)
    , query_settings(configuration_->getQuerySettings(context_))
    , format_settings(std::move(format_settings_))
    , sample_block(sample_block_)
    , context(context_)
    , write_access_check(std::move(write_access_check_))
{
}

StorageObjectStorageSink::~StorageObjectStorageSink()
{
    if (isCancelled())
        cancelBuffers();
}

SinkPtr PartitionedStorageObjectStorageSink::createSinkForPartition(const String & partition_id)
{
    auto file_path = configuration->getPathForWrite(partition_id).path;

    validateNamespace(configuration->getNamespace(), configuration);
    validateKey(file_path);

    /// A partition id can make the key fully qualified, e.g. `s3://other-bucket/x.tsv` for the template `{_partition_id}.tsv`,
    /// and the S3 object storage would then write to that bucket instead of the one whose URI is checked below.
    /// Other object storages write such a key as a literal name.
    if (object_storage->getType() == ObjectStorageType::S3 && !configuration->supportsFullyQualifiedPaths()
        && trySplitFullyQualifiedObjectPath(file_path))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The key {} of a partition refers to another bucket, which is not allowed",
            file_path);

    /// The partition id comes from the data, so its destination is checked before anything is written to it.
    /// The key is checked before it is looked up too, so that an existing object outside the grant is not disclosed.
    if (write_access_check)
        write_access_check(context, configuration->getURIForAccessCheck(file_path));

    /// A key renamed by `s3_create_new_file_on_insert` can be outside the grant, e.g. `data.1.tsv` for `data.tsv`.
    std::function<void(const String &)> check_new_key;
    if (write_access_check)
        check_new_key = [&](const String & new_key) { write_access_check(context, configuration->getURIForAccessCheck(new_key)); };

    if (auto new_key = checkAndGetNewFileOnInsertIfNeeded(
            *object_storage, *configuration, query_settings, file_path, /* sequence_number */1, check_new_key))
        file_path = *new_key;

    last_written_object_path = file_path;

    return std::make_shared<StorageObjectStorageSink>(
        file_path,
        object_storage,
        format_settings,
        std::make_shared<Block>(partition_strategy->getFormatHeader()),
        context,
        configuration->format,
        configuration->compression_method,
        /* format_filter_info */ nullptr,
        /* fail_if_exists */ query_settings.create_new_file_on_insert && !query_settings.truncate_on_insert);
}

}
