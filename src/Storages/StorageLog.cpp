#include <base/pathToString.h>
#include <Storages/StorageLog.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageLogSettings.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/VirtualColumnUtils.h>

#include <Columns/ColumnArray.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/assert_cast.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>

#include <Interpreters/evaluateConstantExpression.h>

#include <Parsers/ASTCheckQuery.h>

#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionCodecFirstApplicable.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/TypeTree.h>

#include <Interpreters/Context.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromAppendOnlyFile.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupEntryFromSmallFile.h>
#include <Backups/BackupEntryWrappedWith.h>
#include <Backups/IBackup.h>
#include <Backups/RestorerFromBackup.h>

#include <Disks/TemporaryFileOnDisk.h>
#include <Disks/IDiskTransaction.h>

#include <algorithm>
#include <chrono>

#include <boost/range/adaptor/map.hpp>


#define DBMS_STORAGE_LOG_DATA_FILE_EXTENSION ".bin"
#define DBMS_STORAGE_LOG_MARKS_FILE_NAME "__marks.mrk"


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_compress_block_size;
    extern const SettingsSeconds max_execution_time;
}

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int DUPLICATE_COLUMN;
    extern const int SIZES_OF_MARKS_FILES_ARE_INCONSISTENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int INCORRECT_FILE_NAME;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
}

/// NOTE: The lock `StorageLog::rwlock` is NOT kept locked while reading,
/// because we read ranges of data that do not change.
class LogSource final : public ISource
{
    static Block getHeader(const NamesAndTypesList & physical, const NamesAndTypesList & virtuals)
    {
        Block res;
        for (const auto & name_type : physical)
            res.insert({name_type.type->createColumn(), name_type.type, name_type.name});
        for (const auto & name_type : virtuals)
            res.insert({name_type.type->createColumn(), name_type.type, name_type.name});
        return res;
    }

public:
    LogSource(
        NamesAndTypesList physical_columns_,
        NamesAndTypesList virtual_columns_,
        size_t block_size_,
        std::shared_ptr<const StorageLog> storage_,
        size_t rows_limit_,
        const std::vector<size_t> & offsets_,
        const std::vector<size_t> & file_sizes_,
        bool limited_by_file_sizes_,
        ReadSettings read_settings_)
        : ISource(std::make_shared<const Block>(getHeader(physical_columns_, virtual_columns_)))
        , physical_columns(std::move(physical_columns_))
        , virtual_columns(std::move(virtual_columns_))
        , block_size(block_size_)
        , storage(std::move(storage_))
        , rows_limit(rows_limit_)
        , offsets(offsets_)
        , file_sizes(file_sizes_)
        , limited_by_file_sizes(limited_by_file_sizes_)
        , read_settings(std::move(read_settings_))
    {
    }

    String getName() const override { return "Log"; }

protected:
    Chunk generate() override;

private:
    NameAndTypePair getColumnOnDisk(const NameAndTypePair & column) const;

    /// Returns the cache key for the SubstreamsCache and DeserializeStatesCache.
    /// All columns from the same Nested group must share the same cache
    /// so that shared substreams (like Nested array offsets) are read only once
    /// from the underlying file stream.
    String getCacheKey(const NameAndTypePair & name_and_type_on_disk) const;
    void fillPhysicalColumns(Columns & result_columns, size_t max_rows_to_read);
    void fillVirtualColumns(Columns & result_columns, UInt64 num_rows) const;

    const NamesAndTypesList physical_columns;
    const NamesAndTypesList virtual_columns;
    const size_t block_size;
    const std::shared_ptr<const StorageLog> storage;
    const size_t rows_limit;      /// The maximum number of rows that can be read
    size_t rows_read = 0;
    bool is_finished = false;
    const std::vector<size_t> offsets;
    const std::vector<size_t> file_sizes;
    const bool limited_by_file_sizes;
    const ReadSettings read_settings;

    struct Stream
    {
        Stream(const DiskPtr & disk, const String & data_path, size_t offset, size_t file_size, bool limited_by_file_size, ReadSettings read_settings_)
        {
            plain = disk->readFile(data_path, read_settings_.adjustBufferSize(file_size));

            /// Limit reads to the file size that was snapshotted under the read lock.
            /// The file may have grown since (due to concurrent inserts after lock release),
            /// but we must not read beyond the snapshotted range.
            plain->setReadUntilPosition(file_size);

            if (offset)
                plain->seek(offset, SEEK_SET);

            /// `allow_different_codecs = true`: the data file is append-only, so blocks written by
            /// different inserts may use different codecs - in particular after a server upgrade that
            /// changes the default compression codec (e.g. `LZ4` -> `ZSTD`). Each compressed block is
            /// self-describing (the codec method byte is in its header), so a mixed-codec stream is valid.
            if (limited_by_file_size)
            {
                limited.emplace(*plain, LimitReadBuffer::Settings{.read_no_more = file_size - offset});
                compressed.emplace(*limited, /* allow_different_codecs = */ true);
            }
            else
                compressed.emplace(*plain, /* allow_different_codecs = */ true);
        }

        std::unique_ptr<ReadBufferFromFileBase> plain;
        std::optional<LimitReadBuffer> limited;
        std::optional<CompressedReadBuffer> compressed;
    };

    using FileStreams = std::map<String, Stream>;
    FileStreams streams;

    using DeserializeState = ISerialization::DeserializeBinaryBulkStatePtr;
    using DeserializeStates = std::map<String, DeserializeState>;
    DeserializeStates deserialize_states;

    void readPrefix(const NameAndTypePair & name_and_type, ISerialization::SubstreamsCache & cache, ISerialization::SubstreamsDeserializeStatesCache & deserialize_state_cache);
    void readData(const NameAndTypePair & name_and_type, MutableColumnPtr & column, size_t max_rows_to_read, ISerialization::SubstreamsCache & cache);
    void checkArrayOffsets(const IColumn & column, const String & column_name) const;
    bool isFinished();
};

NameAndTypePair LogSource::getColumnOnDisk(const NameAndTypePair & column) const
{
    const auto & storage_columns = storage->columns_with_collected_nested;

    /// A special case when we read subcolumn of shared offsets of Nested.
    /// E.g. instead of requested column "n.arr1.size0" we must read column "n.size0" from disk.
    auto name_in_storage = column.getNameInStorage();
    if (column.getSubcolumnName() == "size0" && Nested::isSubcolumnOfNested(name_in_storage, storage_columns))
    {
        auto nested_name_in_storage = Nested::splitName(name_in_storage).first;
        auto new_name = Nested::concatenateName(nested_name_in_storage, column.getSubcolumnName());
        return storage_columns.getColumnOrSubcolumn(GetColumnsOptions::All, new_name);
    }

    return column;
}

String LogSource::getCacheKey(const NameAndTypePair & name_and_type_on_disk) const
{
    auto name_in_storage = name_and_type_on_disk.getNameInStorage();

    /// If this column is part of a Nested group, use the Nested name as the cache key.
    /// This ensures that all subcolumns of the same Nested (e.g. "c1.c2.64" and "c1.size0")
    /// share the same SubstreamsCache, so that shared substreams like Nested array offsets
    /// are read only once from the underlying file stream.
    if (Nested::isSubcolumnOfNested(name_in_storage, storage->columns_with_collected_nested))
        return Nested::splitName(name_in_storage).first;

    return name_in_storage;
}

Chunk LogSource::generate()
{
    auto component_guard = Coordination::setCurrentComponent("LogSource::generate");
    if (isFinished())
    {
        /// Close the files (before destroying the object).
        /// When many sources are created, but simultaneously reading only a few of them,
        /// buffers don't waste memory.
        streams.clear();
        return {};
    }

    size_t max_rows_to_read = std::min(block_size, rows_limit - rows_read);

    Columns result_columns;
    result_columns.reserve(getPort().getHeader().columns());
    fillPhysicalColumns(result_columns, max_rows_to_read);

    UInt64 num_rows = result_columns.empty() ? 0 : result_columns.front()->size();
    if (!result_columns.empty())
        fillVirtualColumns(result_columns, num_rows);

    if (num_rows)
        rows_read += num_rows;
    else
        is_finished = true;

    if (isFinished())
    {
        /// Close the files (before destroying the object).
        /// When many sources are created, but simultaneously reading only a few of them,
        /// buffers don't waste memory.
        streams.clear();
    }

    return Chunk(std::move(result_columns), num_rows);
}

void LogSource::fillPhysicalColumns(Columns & result_columns, size_t max_rows_to_read)
{
    std::unordered_map<String, ISerialization::SubstreamsCache> caches;
    std::unordered_map<String, ISerialization::SubstreamsDeserializeStatesCache> deserialize_states_caches;

    /// First, read prefixes for all physical columns/subcolumns.
    for (const auto & name_and_type : physical_columns)
    {
        auto name_and_type_on_disk = getColumnOnDisk(name_and_type);
        auto cache_key = getCacheKey(name_and_type_on_disk);
        readPrefix(name_and_type_on_disk, caches[cache_key], deserialize_states_caches[cache_key]);
    }

    /// Second, read the data of all physical columns/subcolumns.
    for (const auto & name_type : physical_columns)
    {
        MutableColumnPtr column;
        auto name_type_on_disk = getColumnOnDisk(name_type);

        try
        {
            column = name_type_on_disk.type->createColumn(*IDataType::getSerialization(name_type_on_disk));
            readData(name_type_on_disk, column, max_rows_to_read, caches[getCacheKey(name_type_on_disk)]);
        }
        catch (Exception & e)
        {
            e.addMessage("while reading column " + name_type_on_disk.name + " at " + fullPath(storage->disk, storage->table_path));
            throw;
        }

        if (!column->empty())
            result_columns.emplace_back(std::move(column));
    }
}

void LogSource::fillVirtualColumns([[maybe_unused]] Columns & result_columns, [[maybe_unused]] UInt64 num_rows) const
{
    if (!virtual_columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown virtual columns: '{}'", virtual_columns.getNames());
}

void LogSource::readPrefix(const NameAndTypePair & name_and_type, ISerialization::SubstreamsCache & cache, ISerialization::SubstreamsDeserializeStatesCache & deserialize_state_cache)
{
    if (deserialize_states.contains(name_and_type.name))
        return;

    auto serialization = IDataType::getSerialization(name_and_type);

    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
    {
        if (cache.contains(ISerialization::getSubstreamsCacheKeyForStream(path)))
            return nullptr;

        String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});

        const auto & data_file_it = storage->data_files_by_names.find(data_file_name);
        if (data_file_it == storage->data_files_by_names.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No information about file {} in StorageLog", data_file_name);
        const auto & data_file = *data_file_it->second;

        size_t offset = 0;
        size_t file_size = file_sizes[data_file.index];

        auto it = streams.try_emplace(data_file_name, storage->disk, data_file.path, offset, file_size, limited_by_file_sizes, read_settings).first;
        return &it->second.compressed.value();
    };

    serialization->deserializeBinaryBulkStatePrefix(settings, deserialize_states[name_and_type.name], &deserialize_state_cache);
}

void LogSource::readData(const NameAndTypePair & name_and_type, MutableColumnPtr & column,
    size_t max_rows_to_read, ISerialization::SubstreamsCache & cache)
{
    ISerialization::DeserializeBinaryBulkSettings settings; /// TODO Use avg_value_size_hint.
    const auto & [name, type] = name_and_type;
    auto serialization = IDataType::getSerialization(name_and_type);

    settings.getter = [&] (const ISerialization::SubstreamPath & path) -> ReadBuffer *
    {
        if (cache.contains(ISerialization::getSubstreamsCacheKeyForStream(path)))
            return nullptr;

        String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});

        const auto & data_file_it = storage->data_files_by_names.find(data_file_name);
        if (data_file_it == storage->data_files_by_names.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No information about file {} in StorageLog", data_file_name);
        const auto & data_file = *data_file_it->second;

        size_t offset = offsets[data_file.index];
        size_t file_size = file_sizes[data_file.index];

        auto it = streams.try_emplace(data_file_name, storage->disk, data_file.path, offset, file_size, limited_by_file_sizes, read_settings).first;
        return &it->second.compressed.value();
    };

    serialization->deserializeBinaryBulkWithMultipleStreams(*column, max_rows_to_read, settings, deserialize_states[name], &cache);
    if (column->getDataType() != name_and_type.type->getColumnType())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected return type when reading column '{}' from {}. Expected {}. Got {}",
            name_and_type.name,
            storage->getStorageID().getFullTableName(),
            name_and_type.type->getColumnType(),
            column->getDataType());

    checkArrayOffsets(*column, name_and_type.name);
    column->forEachSubcolumnRecursively([&](const IColumn & subcolumn) { checkArrayOffsets(subcolumn, name_and_type.name); });
}

void LogSource::checkArrayOffsets(const IColumn & column, const String & column_name) const
{
    const auto * array = typeid_cast<const ColumnArray *>(&column);
    if (!array)
        return;

    /// An array holds as many elements as its last offset says: a shorter elements column makes
    /// sizeAt() report a size that is not there, and consumers read past the end of the elements.
    const auto & array_offsets = array->getOffsets();
    size_t last_offset = array_offsets.empty() ? 0 : array_offsets.back();
    if (last_offset != array->getData().size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Array offsets of column '{}' in {} are inconsistent with its elements: the last offset is {}, "
            "but there are {} elements. The data is likely damaged",
            column_name,
            storage->getStorageID().getFullTableName(),
            last_offset,
            array->getData().size());
}

bool LogSource::isFinished()
{
    if (is_finished)
        return true;

    /// Check for row limit.
    if (rows_read == rows_limit)
    {
        is_finished = true;
        return true;
    }

    if (limited_by_file_sizes)
    {
        /// One data file can be exhausted while the others still hold rows: an array of only empty
        /// arrays writes no elements at all, and a LowCardinality dictionary file holds only a header,
        /// read before the first row.
        auto at_eof = [](auto & name_and_stream) { return name_and_stream.second.compressed->eof(); };
        if (!streams.empty() && std::ranges::all_of(streams, at_eof))
        {
            is_finished = true;
            return true;
        }
    }

    return false;
}


/// NOTE: The lock `StorageLog::rwlock` is kept locked in exclusive mode while writing.
class LogSink final : public SinkToStorage
{
public:
    using WriteLock = std::unique_lock<std::shared_timed_mutex>;

    explicit LogSink(
        StorageLog & storage_, const StorageMetadataPtr & metadata_snapshot_, WriteLock && lock_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , storage(storage_)
        , metadata_snapshot(metadata_snapshot_)
        , storage_snapshot(std::make_shared<StorageSnapshot>(storage, metadata_snapshot))
        , lock(std::move(lock_))
    {
        if (!lock)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

        /// Ensure that marks are loaded because we're going to update them.
        storage.loadMarks(lock);

        /// If there were no files, save zero file sizes to be able to rollback in case of error.
        storage.saveFileSizes(lock);
    }

    String getName() const override { return "LogSink"; }

    ~LogSink() override
    {
        auto component_guard = Coordination::setCurrentComponent("LogSink::~LogSink");
        try
        {
            if (!done)
            {
                /// Rollback partial writes.
                /// It must not be interrupted by the memory limit: otherwise the table is left with
                /// the in-memory marks out of sync, and the next `INSERT` fails with a logical error.
                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

                /// Remove excessive marks first: it cannot fail, unlike the truncation of files below.
                storage.removeUnsavedMarks(lock);

                /// No more writing.
                for (auto & [_, stream] : streams)
                {
                    stream.cancel();
                }
                streams.clear();

                /// Truncate files to the older sizes.
                storage.file_checker.repair();
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    void consume(Chunk & chunk) override;
    void onFinish() override;

private:
    StorageLog & storage;
    StorageMetadataPtr metadata_snapshot;
    StorageSnapshotPtr storage_snapshot;
    WriteLock lock;
    bool done = false;

    struct Stream
    {
        Stream(const DiskPtr & disk, const String & data_path, size_t initial_data_size, CompressionCodecPtr codec, size_t max_compress_block_size) :
            plain(disk->writeFile(data_path, max_compress_block_size, WriteMode::Append)),
            compressed(*plain, std::move(codec), max_compress_block_size),
            plain_offset(initial_data_size)
        {
        }

        std::unique_ptr<WriteBuffer> plain;
        CompressedWriteBuffer compressed;

        /// How many bytes were in the file at the time the Stream was created.
        size_t plain_offset;

        /// Used to not write shared offsets of columns for nested structures multiple times.
        bool written = false;

        void finalize()
        {
            compressed.next();
            compressed.finalize();

            plain->next();
            plain->finalize();
        }

        void cancel()
        {
            compressed.cancel();
            plain->cancel();
        }
    };

    using FileStreams = std::map<String, Stream>;
    FileStreams streams;

    using SerializeState = ISerialization::SerializeBinaryBulkStatePtr;
    using SerializeStates = std::map<String, SerializeState>;
    SerializeStates serialize_states;

    ISerialization::OutputStreamGetter createStreamGetter(const NameAndTypePair & name_and_type);

    CompressionCodecPtr getCodecOrDefault(const String & column_name, const ISerialization::SubstreamPath & substream_path) const;

    void writeData(const NameAndTypePair & name_and_type, const IColumn & column);
};


void LogSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("LogSink::consume");
    auto block = getHeader().cloneWithColumns(chunk.getColumns());
    metadata_snapshot->check(block, true);

    for (auto & stream : streams | boost::adaptors::map_values)
        stream.written = false;

    for (size_t i = 0; i < block.columns(); ++i)
    {
        const ColumnWithTypeAndName & column = block.safeGetByPosition(i);
        writeData(NameAndTypePair(column.name, column.type), *column.column);
    }
}


void LogSink::onFinish()
{
    auto component_guard = Coordination::setCurrentComponent("LogSink::onFinish");
    if (done)
        return;

    for (auto & stream : streams | boost::adaptors::map_values)
        stream.written = false;

    ISerialization::SerializeBinaryBulkSettings settings;
    for (const auto & column : getHeader())
    {
        auto it = serialize_states.find(column.name);
        if (it != serialize_states.end())
        {
            settings.getter = createStreamGetter(NameAndTypePair(column.name, column.type));
            auto serialization = column.type->getDefaultSerialization();
            serialization->serializeBinaryBulkStateSuffix(settings, it->second);
        }
    }

    /// Finish write.
    for (auto & stream : streams | boost::adaptors::map_values)
        stream.finalize();
    streams.clear();

    storage.saveMarksAndFileSizes(lock);
    storage.updateTotalRows(lock);
    ++storage.data_version;

    done = true;

    /// unlock should be done from the same thread as lock, and dtor may be
    /// called from different thread, so it should be done here (at least in
    /// case of no exceptions occurred)
    lock.unlock();
}


ISerialization::OutputStreamGetter LogSink::createStreamGetter(const NameAndTypePair & name_and_type)
{
    return [this, name_and_type] (const ISerialization::SubstreamPath & path) -> WriteBuffer *
    {
        String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});
        auto it = streams.find(data_file_name);
        if (it == streams.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream was not created when writing data in LogSink");

        Stream & stream = it->second;
        if (stream.written)
            return nullptr;

        return &stream.compressed;
    };
}


CompressionCodecPtr LogSink::getCodecOrDefault(const String & column_name, const ISerialization::SubstreamPath & substream_path) const
{
    const auto & default_codec = CompressionCodecFactory::instance().getDefaultCodec();
    auto get_codec_or_default = [&](const auto & column_desc) -> CompressionCodecPtr
    {
        if (!column_desc.codec)
            return default_codec;

        /// `FirstApplicable` selects the codec for the data type of every substream, as in `MergeTree`: the structural
        /// substreams (e.g. the sizes of an array) keep only generic codecs. Other codecs keep applying to the whole
        /// column type here, so that the data written by the previous versions does not change.
        if (CompressionCodecFirstApplicable::isInChain(column_desc.codec))
        {
            const bool is_data_substream = ISerialization::isSpecialCompressionAllowed(substream_path);
            return CompressionCodecFactory::instance().get(
                column_desc.codec,
                is_data_substream ? substream_path.back().data.type.get() : nullptr,
                default_codec,
                /*only_generic=*/!is_data_substream);
        }

        return CompressionCodecFactory::instance().get(column_desc.codec, column_desc.type, default_codec);
    };

    const auto & columns = metadata_snapshot->columns;
    if (const auto * column_desc = columns.tryGet(column_name))
        return get_codec_or_default(*column_desc);

    const auto & virtual_columns = metadata_snapshot->virtuals;
    if (const auto * virtual_desc = virtual_columns.tryGetDescription(column_name, VirtualsKind::All, VirtualsMaterializationPlace::Reader))
        return get_codec_or_default(*virtual_desc);

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column name: {}", column_name);
}


void LogSink::writeData(const NameAndTypePair & name_and_type, const IColumn & column)
{
    ISerialization::SerializeBinaryBulkSettings settings;
    const auto & [name, type] = name_and_type;
    auto serialization = type->getDefaultSerialization();

    serialization->enumerateStreams([&] (const ISerialization::SubstreamPath & path)
    {
        String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});
        auto it = streams.find(data_file_name);
        if (it == streams.end())
        {
            const auto & data_file_it = storage.data_files_by_names.find(data_file_name);
            if (data_file_it == storage.data_files_by_names.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "No information about file {} in StorageLog", data_file_name);

            const auto & data_file = *data_file_it->second;
            auto compression = getCodecOrDefault(name_and_type.name, path);

            it = streams.try_emplace(data_file.name, storage.disk, data_file.path,
                                     storage.file_checker.getFileSize(data_file.path),
                                     compression, storage.max_compress_block_size).first;
        }

        auto & stream = it->second;
        if (stream.written)
            return;
    }, type); /// The data type of every substream is needed to select the codec by `FirstApplicable`.

    settings.getter = createStreamGetter(name_and_type);

    if (!serialize_states.contains(name))
         serialization->serializeBinaryBulkStatePrefix(column, settings, serialize_states[name]);

    if (storage.use_marks_file)
    {
        serialization->enumerateStreams([&] (const ISerialization::SubstreamPath & path)
        {
            String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});
            const auto & stream = streams.at(data_file_name);
            if (stream.written)
                return;

            auto & data_file = *storage.data_files_by_names.at(data_file_name);
            auto & marks = data_file.marks;
            size_t prev_num_rows = marks.empty() ? 0 : marks.back().rows;
            auto & mark = marks.emplace_back();
            mark.rows = prev_num_rows + column.size();
            mark.offset = stream.plain_offset + stream.plain->count();
        });
    }

    serialization->serializeBinaryBulkWithMultipleStreams(column, 0, 0, settings, serialize_states[name]);

    serialization->enumerateStreams([&] (const ISerialization::SubstreamPath & path)
    {
        String data_file_name = ISerialization::getFileNameForStream(name_and_type, path, {});
        auto & stream = streams.at(data_file_name);
        if (stream.written)
            return;

        stream.written = true;
        stream.compressed.next();
    });
}


void StorageLog::Mark::write(WriteBuffer & out) const
{
    writeBinaryLittleEndian(rows, out);
    writeBinaryLittleEndian(offset, out);
}


void StorageLog::Mark::read(ReadBuffer & in)
{
    readBinaryLittleEndian(rows, in);
    readBinaryLittleEndian(offset, in);
}


namespace
{
    /// NOTE: We extract the number of rows from the marks.
    /// For normal columns, the number of rows in the block is specified in the marks.
    /// For array columns and nested structures, there are more than one group of marks that correspond to different files
    ///  - for elements (file name.bin) - the total number of array elements in the block is specified,
    ///  - for array sizes (file name.size0.bin) - the number of rows (the whole arrays themselves) in the block is specified.
    /// So for Array data type, first stream is array sizes; and number of array sizes is the number of arrays.
    /// Thus we assume we can always get the real number of rows from the first column.
    constexpr size_t INDEX_WITH_REAL_ROW_COUNT = 0;

    void checkSupportedDataTypes(const ColumnsDescription & columns, const String & storage_name)
    {
        for (const auto & column : columns.getAll())
        {
            auto callback = [&](const IDataType & type)
            {
                /// Variant type requires writing prefix in the discriminators stream. In Log engine
                /// we write prefix before each insert but read it only once before reading the whole file.
                /// To support such cases we need to reimplement serialization/deserialization in the Log engine.
                if (isVariant(type))
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support Variant data type", storage_name);
            };
            forEachInTypeTree(*column.type, callback);
        }
    }
}


StorageLog::~StorageLog() = default;

StorageLog::StorageLog(
    const String & engine_name_,
    DiskPtr disk_,
    const String & relative_path_,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    LoadingStrictnessLevel mode,
    ContextMutablePtr context_)
    : StorageWithCommonVirtualColumns(table_id_)
    , WithMutableContext(context_)
    , engine_name(engine_name_)
    , disk(std::move(disk_))
    , table_path(relative_path_)
    , use_marks_file(engine_name == "Log")
    , marks_file_path(table_path + DBMS_STORAGE_LOG_MARKS_FILE_NAME)
    , file_checker(disk, table_path + "sizes.json")
    /// It also sizes the file write buffer, so it is limited like the compressed block (see `CompressedWriteBuffer`).
    , max_compress_block_size(std::min<size_t>(context_->getSettingsRef()[Setting::max_compress_block_size], DBMS_MAX_DECOMPRESSED_SIZE))
{
    checkSupportedDataTypes(columns_, getName());
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (relative_path_.empty())
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Storage {} requires data path", getName());

    /// Enumerate data files.
    for (const auto & column : storage_metadata.getColumns().getAllPhysical())
        addDataFiles(column);

    /// Ensure the file checker is initialized.
    if (file_checker.empty())
    {
        for (const auto & data_file : data_files)
            file_checker.setEmpty(data_file.path);
        if (use_marks_file)
            file_checker.setEmpty(marks_file_path);
    }

    if (!expectsExistingState(mode))
    {
        /// create directories if they do not exist
        disk->createDirectories(table_path);
    }
    else
    {
        try
        {
            file_checker.repair();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    columns_with_collected_nested = ColumnsDescription{Nested::collect(columns_.getAll())};
    total_bytes = file_checker.getTotalSize();
}

VirtualColumnsDescription StorageLog::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageLog::addDataFiles(const NameAndTypePair & column)
{
    if (data_files_by_names.contains(column.name))
        throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Duplicate column with name {} in constructor of StorageLog.",
            column.name);

    ISerialization::StreamCallback stream_callback = [&] (const ISerialization::SubstreamPath & substream_path)
    {
        String data_file_name = ISerialization::getFileNameForStream(column, substream_path, {});
        if (!data_files_by_names.contains(data_file_name))
        {
            DataFile & data_file = data_files.emplace_back();
            data_file.name = data_file_name;
            data_file.path = table_path + data_file_name + DBMS_STORAGE_LOG_DATA_FILE_EXTENSION;
            data_file.index = num_data_files++;
            data_files_by_names.emplace(data_file_name, nullptr);
        }
    };

    column.type->getDefaultSerialization()->enumerateStreams(stream_callback);

    for (auto & data_file : data_files)
        data_files_by_names[data_file.name] = &data_file;
}


void StorageLog::loadMarks(std::chrono::seconds lock_timeout)
{
    if (!use_marks_file || marks_loaded)
        return;

    /// We load marks with an exclusive lock (i.e. the write lock) because we don't want
    /// a data race between two threads trying to load marks simultaneously.
    WriteLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    loadMarks(lock);
}

void StorageLog::loadMarks(const WriteLock & lock /* already locked exclusively */)
{
    if (!use_marks_file || marks_loaded)
        return;

    size_t num_marks = 0;
    if (disk->existsFile(marks_file_path))
    {
        size_t file_size = disk->getFileSize(marks_file_path);
        if (file_size % (num_data_files * sizeof(Mark)) != 0)
            throw Exception(ErrorCodes::SIZES_OF_MARKS_FILES_ARE_INCONSISTENT, "Size of marks file is inconsistent");

        num_marks = file_size / (num_data_files * sizeof(Mark));

        for (auto & data_file : data_files)
            data_file.marks.resize(num_marks);

        std::unique_ptr<ReadBuffer> marks_rb = disk->readFile(marks_file_path, getReadSettings().adjustBufferSize(32768));
        for (size_t i = 0; i != num_marks; ++i)
        {
            for (auto & data_file : data_files)
            {
                Mark mark{};
                mark.read(*marks_rb);
                data_file.marks[i] = mark;
            }
        }
    }

    marks_loaded = true;
    num_marks_saved = num_marks;

    /// We need marks to calculate the number of rows, and now we have the marks.
    updateTotalRows(lock);
}

void StorageLog::saveMarks(const WriteLock & /* already locked for writing */)
{
    if (!use_marks_file)
        return;

    size_t num_marks = num_data_files ? data_files[0].marks.size() : 0;
    if (num_marks_saved == num_marks)
        return;

    for (const auto & data_file : data_files)
    {
        if (data_file.marks.size() != num_marks)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of marks generated from block. Makes no sense.");
    }

    size_t start = num_marks_saved;
    auto marks_stream = disk->writeFile(marks_file_path, 4096, WriteMode::Append);

    for (size_t i = start; i != num_marks; ++i)
    {
        for (const auto & data_file : data_files)
        {
            const auto & mark = data_file.marks[i];
            mark.write(*marks_stream);
        }
    }

    marks_stream->next();
    marks_stream->finalize();

    num_marks_saved = num_marks;
}


void StorageLog::removeUnsavedMarks(const WriteLock & /* already locked for writing */)
{
    if (!use_marks_file)
        return;

    for (auto & data_file : data_files)
    {
        if (data_file.marks.size() > num_marks_saved)
            data_file.marks.resize(num_marks_saved);
    }
}


void StorageLog::saveFileSizes(const WriteLock & /* already locked for writing */)
{
    std::vector<String> paths;
    paths.reserve(data_files.size() + 1);
    for (const auto & data_file : data_files)
        paths.push_back(data_file.path);

    if (use_marks_file)
        paths.push_back(marks_file_path);

    file_checker.updateAndSave(paths);
    total_bytes = file_checker.getTotalSize();
}


void StorageLog::saveMarksAndFileSizes(const WriteLock & lock)
{
    /// The marks file is itself one of the files whose size is recorded, so the count of saved marks
    /// is only valid while those sizes are: repair() truncates the file back to the recorded size.
    size_t num_marks_saved_before = num_marks_saved;
    try
    {
        saveMarks(lock);
        saveFileSizes(lock);
    }
    catch (...)
    {
        num_marks_saved = num_marks_saved_before;
        throw;
    }
}


void StorageLog::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    chassert(table_path != new_path_to_table_data);
    {
        disk->createDirectories(new_path_to_table_data);
        disk->moveDirectory(table_path, new_path_to_table_data);

        table_path = new_path_to_table_data;
        file_checker.setPath(table_path + "sizes.json");

        for (auto & data_file : data_files)
            data_file.path = table_path + fileName(data_file.path);

        marks_file_path = table_path + DBMS_STORAGE_LOG_MARKS_FILE_NAME;
    }
    renameInMemory(new_table_id);
}

static std::chrono::seconds getLockTimeout(ContextPtr context)
{
    const Settings & settings = context->getSettingsRef();
    Int64 lock_timeout = settings[Setting::lock_acquire_timeout].totalSeconds();
    if (settings[Setting::max_execution_time].totalSeconds() != 0 && settings[Setting::max_execution_time].totalSeconds() < lock_timeout)
        lock_timeout = settings[Setting::max_execution_time].totalSeconds();
    return saturatedSeconds(lock_timeout);
}

size_t StorageLog::getMaxReadStreams(size_t num_streams, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::getMaxReadStreams");
    if (!use_marks_file)
        return 1;

    const auto lock_timeout = getLockTimeout(local_context);
    loadMarks(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    /// An empty table still produces one `NullSource` in `createReadingPipe`.
    return std::min(num_streams, std::max(1uz, data_files[INDEX_WITH_REAL_ROW_COUNT].marks.size()));
}

void StorageLog::drop()
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::drop");
    disk->removeRecursive(table_path);
}

void StorageLog::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr local_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::truncate");
    WriteLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    /// We need to remove files here instead of doing truncate because truncate can break hardlinks used by concurrent backups
    auto clear_tx = disk->createTransaction();

    for (auto & data_file : data_files)
        clear_tx->removeFileIfExists(data_file.path);

    if (use_marks_file)
        clear_tx->removeFileIfExists(marks_file_path);

    clear_tx->removeFileIfExists(file_checker.getPath());
    clear_tx->commit();

    for (auto & data_file : data_files)
    {
        data_file.marks.clear();
        file_checker.setEmpty(data_file.path);
    }

    if (use_marks_file)
        file_checker.setEmpty(marks_file_path);

    marks_loaded = true;
    num_marks_saved = 0;
    total_rows = 0;
    total_bytes = 0;
    ++data_version;
    getContext()->clearMMappedFileCache();
}

Pipe StorageLog::createReadingPipe(
    const Names & column_names,
    ContextPtr local_context,
    const StorageSnapshotPtr & storage_snapshot,
    size_t max_block_size,
    size_t num_streams
)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::createReadingPipe");
    auto lock_timeout = getLockTimeout(local_context);
    loadMarks(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    if (!num_data_files || !file_checker.getFileSize(data_files[INDEX_WITH_REAL_ROW_COUNT].path))
        return Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names))));

    const Marks & marks_with_real_row_count = data_files[INDEX_WITH_REAL_ROW_COUNT].marks;
    size_t num_marks = marks_with_real_row_count.size();

    size_t max_streams = use_marks_file ? num_marks : 1;
    num_streams = std::min(num_streams, max_streams);

    std::vector<size_t> offsets;
    offsets.resize(num_data_files, 0);

    std::vector<size_t> file_sizes;
    file_sizes.resize(num_data_files, 0);
    for (const auto & data_file : data_files)
        file_sizes[data_file.index] = file_checker.getFileSize(data_file.path);

    /// For TinyLog (use_marks_file == false) there is no row limit and we just read
    /// the data files up to their sizes.
    bool limited_by_file_sizes = !use_marks_file;
    size_t row_limit = std::numeric_limits<size_t>::max();

    ReadSettings read_settings = local_context->getReadSettings();
    Pipes pipes;

    auto [physical_column_names, virtual_column_names] = VirtualColumnUtils::splitPhysicalAndVirtualColumnNames(column_names, storage_snapshot);
    auto physical_columns = Nested::convertToSubcolumns(storage_snapshot->getColumnsByNames(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), physical_column_names));
    auto virtual_columns = storage_snapshot->getColumnsByNames(GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader), virtual_column_names);

    for (size_t stream = 0; stream < num_streams; ++stream)
    {
        if (use_marks_file)
        {
            size_t mark_begin = stream * num_marks / num_streams;
            size_t mark_end = (stream + 1) * num_marks / num_streams;
            size_t start_row = mark_begin ? marks_with_real_row_count[mark_begin - 1].rows : 0;
            size_t end_row = mark_end ? marks_with_real_row_count[mark_end - 1].rows : 0;
            row_limit = end_row - start_row;
            for (const auto & data_file : data_files)
                offsets[data_file.index] = data_file.marks[mark_begin].offset;
        }

        pipes.emplace_back(std::make_shared<LogSource>(
            physical_columns,
            virtual_columns,
            max_block_size,
            std::static_pointer_cast<const StorageLog>(shared_from_this()),
            row_limit,
            offsets,
            file_sizes,
            limited_by_file_sizes,
            read_settings));
    }

    /// No need to hold lock while reading because we read fixed range of data that does not change while appending more data.
    return Pipe::unitePipes(std::move(pipes));
}

void StorageLog::readImpl(
    QueryPlan & plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    plan.addStep(std::make_unique<ReadFromStorageLogStep>(
        column_names,
        local_context,
        std::static_pointer_cast<StorageLog>(shared_from_this()),
        storage_snapshot,
        max_block_size,
        num_streams));
}

SinkToStoragePtr StorageLog::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::write");
    WriteLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    return std::make_shared<LogSink>(*this, metadata_snapshot, std::move(lock));
}

IStorage::DataValidationTasksPtr StorageLog::getCheckTaskList(
    const std::variant<std::monostate, ASTPtr, String> & check_task_filter, ContextPtr local_context)
{
    if (!std::holds_alternative<std::monostate>(check_task_filter))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CHECK PART/PARTITION are not supported for {}", getName());

    ReadLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    return std::make_unique<DataValidationTasks>(file_checker.getDataValidationTasks(), std::move(lock));
}

std::optional<CheckResult> StorageLog::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::checkDataNext");
    return file_checker.checkNextEntry(assert_cast<DataValidationTasks *>(check_task_list.get())->file_checker_tasks);
}

IStorage::ColumnSizeByName StorageLog::getColumnSizes() const
{
    ReadLock lock{rwlock, std::chrono::seconds(DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    ColumnSizeByName column_sizes;

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    for (const auto & column : metadata_snapshot->getColumns().getAllPhysical())
    {
        ISerialization::StreamCallback stream_callback = [&, this] (const ISerialization::SubstreamPath & substream_path)
        {
            String data_file_name = ISerialization::getFileNameForStream(column, substream_path, {});
            auto it = data_files_by_names.find(data_file_name);
            if (it != data_files_by_names.end())
            {
                const auto & data_file = *it->second;
                column_sizes[column.name].data_compressed += file_checker.getFileSize(data_file.path);
            }
        };

        auto serialization = column.type->getDefaultSerialization();
        serialization->enumerateStreams(stream_callback);
    }

    return column_sizes;
}

void StorageLog::updateTotalRows(const WriteLock &)
{
    if (!use_marks_file || !marks_loaded)
        return;

    if (num_data_files)
        total_rows = data_files[INDEX_WITH_REAL_ROW_COUNT].marks.empty() ? 0 : data_files[INDEX_WITH_REAL_ROW_COUNT].marks.back().rows;
    else
        total_rows = 0;
}

bool StorageLog::hasNothingToBackUp() const
{
    if (!num_data_files)
        return true;

    /// Recorded bytes in any column mean there is something to preserve, whatever the row signal says:
    /// a leading column can serialize to nothing while a later one holds the rows, and a table whose
    /// marks file went missing still has its data on disk.
    for (const auto & data_file : data_files)
        if (file_checker.getFileSize(data_file.path))
            return false;

    /// No column occupies bytes, which is legitimate for a column of empty aggregate states. For `Log`
    /// the marks are then what say whether there are rows; `TinyLog` keeps none and cannot tell.
    return !use_marks_file
        || data_files[INDEX_WITH_REAL_ROW_COUNT].marks.empty()
        || data_files[INDEX_WITH_REAL_ROW_COUNT].marks.back().rows == 0;
}

std::optional<UInt64> StorageLog::totalRows(ContextPtr) const
{
    if (use_marks_file && marks_loaded)
        return total_rows;

    if (!total_bytes)
        return 0;

    return {};
}

std::optional<UInt64> StorageLog::totalBytes(ContextPtr) const
{
    return total_bytes;
}

std::optional<UInt128> StorageLog::getModificationHash(const StorageSnapshotPtr & storage_snapshot, ContextPtr) const
{
    /// The hash relies on the table UUID to distinguish incarnations of a same-named table together with
    /// the monotonic `data_version`. Without a UUID (e.g. a table in an `Ordinary` database) DROP + CREATE
    /// restarts `data_version` from the same value, so a recreated table holding different data could
    /// produce the same hash. There is no per-incarnation identity to fold in, so fail closed.
    if (!getStorageID().hasUUID())
        return {};

    /// Sample under the read lock so the hash observes the same committed state a normal read would.
    /// An in-progress INSERT/TRUNCATE holds `rwlock` exclusively and may have already changed the files
    /// without yet publishing the new `data_version`/totals; sampling without the lock could read the
    /// pre-write state while a read starting at the same moment would see post-write data, letting
    /// `query_cache_use_only_when_data_was_not_changed` serve a stale result.
    ///
    /// The lock must be non-blocking: `getModificationHash` is called while scanning `system.tables`,
    /// which can happen while this very table is being written - e.g. `CREATE ... ENGINE = Log AS SELECT
    /// * FROM system.tables` holds the write lock during its INSERT and `system.tables` then computes the
    /// new table's hash. A blocking lock would self-deadlock there. So if a write currently holds the
    /// lock, fail closed (return nullopt): a write is in progress, so we conservatively treat the data as
    /// changed rather than risk a stale-but-consistent sample.
    ReadLock lock{rwlock, std::try_to_lock};
    if (!lock)
        return {};

    SipHash hash;
    /// The table UUID distinguishes different incarnations of a table with the same name. The monotonic
    /// `data_version` (bumped on every insert and truncate) guarantees the hash changes whenever the data
    /// changes, even for TRUNCATE followed by reinserting different rows with the same row/byte counts.
    /// The version resets to 0 on restart, so it is paired with the random `data_version_nonce` of this
    /// storage object.
    hash.update(getStorageID().uuid);
    hash.update(storage_snapshot->metadata->getColumns().toString(/*include_comments=*/ false));
    /// Loop-free metadata version: the column string above repeats under a reverted metadata-only `ALTER`
    /// and `data_version` does not move (no data changed). See `IStorage::getMetadataVersionForModificationHash`.
    hash.update(getMetadataVersionForModificationHash());
    hash.update(data_version_nonce);
    hash.update(data_version.load(std::memory_order_relaxed));
    hash.update(total_rows.load(std::memory_order_relaxed));
    hash.update(total_bytes.load(std::memory_order_relaxed));
    return hash.get128();
}

void StorageLog::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::backupData");
    auto lock_timeout = getLockTimeout(backup_entries_collector.getContext());

    loadMarks(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    if (hasNothingToBackUp())
        return;

    auto temp_dir_owner = std::make_shared<TemporaryFileOnDisk>(disk, "tmp/");
    fs::path temp_dir = temp_dir_owner->getRelativePath();
    disk->createDirectories(pathToGenericString(temp_dir));

    const auto & read_settings = backup_entries_collector.getReadSettings();
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    bool copy_encrypted = !backup_settings.decrypt_files_from_encrypted_disks;
    bool allow_checksums_from_remote_paths = backup_settings.allow_checksums_from_remote_paths;

    /// *.bin
    for (const auto & data_file : data_files)
    {
        /// We make a copy of the data file because it can be changed later in write() or in truncate().
        String data_file_name = fileName(data_file.path);
        String hardlink_file_path = pathToGenericString(temp_dir / data_file_name);
        disk->createHardLink(data_file.path, hardlink_file_path);
        BackupEntryPtr backup_entry = std::make_unique<BackupEntryFromAppendOnlyFile>(
            disk, hardlink_file_path, copy_encrypted, file_checker.getFileSize(data_file.path), allow_checksums_from_remote_paths);
        backup_entry = wrapBackupEntryWith(std::move(backup_entry), temp_dir_owner);
        backup_entries_collector.addBackupEntry(joinBackupPath(data_path_in_backup, data_file_name), std::move(backup_entry));
    }

    /// __marks.mrk
    if (use_marks_file)
    {
        /// We make a copy of the data file because it can be changed later in write() or in truncate().
        String marks_file_name = fileName(marks_file_path);
        String hardlink_file_path = pathToGenericString(temp_dir / marks_file_name);
        disk->createHardLink(marks_file_path, hardlink_file_path);
        BackupEntryPtr backup_entry = std::make_unique<BackupEntryFromAppendOnlyFile>(
            disk, hardlink_file_path, copy_encrypted, file_checker.getFileSize(marks_file_path), allow_checksums_from_remote_paths);
        backup_entry = wrapBackupEntryWith(std::move(backup_entry), temp_dir_owner);
        backup_entries_collector.addBackupEntry(joinBackupPath(data_path_in_backup, marks_file_name), std::move(backup_entry));
    }

    /// sizes.json
    String files_info_path = file_checker.getPath();
    backup_entries_collector.addBackupEntry(
        joinBackupPath(data_path_in_backup, fileName(files_info_path)), std::make_unique<BackupEntryFromSmallFile>(disk, files_info_path, read_settings, copy_encrypted));

    /// columns.txt
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    backup_entries_collector.addBackupEntry(
        joinBackupPath(data_path_in_backup, "columns.txt"),
        std::make_unique<BackupEntryFromMemory>(metadata_snapshot->getColumns().getAllPhysical().toString()));

    /// count.txt
    if (use_marks_file)
    {
        size_t num_rows = data_files[INDEX_WITH_REAL_ROW_COUNT].marks.empty() ? 0 : data_files[INDEX_WITH_REAL_ROW_COUNT].marks.back().rows;
        backup_entries_collector.addBackupEntry(
            joinBackupPath(data_path_in_backup, "count.txt"), std::make_unique<BackupEntryFromMemory>(toString(num_rows)));
    }
}

void StorageLog::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    if (!num_data_files)
        return;

    if (!restorer.isNonEmptyTableAllowed() && total_bytes)
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    auto lock_timeout = getLockTimeout(restorer.getContext());
    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageLog>(shared_from_this()), backup, data_path_in_backup, lock_timeout]
        { storage->restoreDataImpl(backup, data_path_in_backup, lock_timeout); });
}

void StorageLog::restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup, std::chrono::seconds lock_timeout)
{
    auto component_guard = Coordination::setCurrentComponent("StorageLog::restoreDataImpl");
    WriteLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    /// Load the marks if not loaded yet. We have to do that now because we're going to update these marks.
    loadMarks(lock);

    /// If there were no files, save zero file sizes to be able to rollback in case of error.
    saveFileSizes(lock);

    try
    {

        /// Append data files.
        for (const auto & data_file : data_files)
        {
            String file_path_in_backup = joinBackupPath(data_path_in_backup, fileName(data_file.path));
            if (!backup->fileExists(file_path_in_backup))
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", file_path_in_backup);

            backup->copyFileToDisk(file_path_in_backup, disk, data_file.path, WriteMode::Append, /* sync= */ false);
        }

        if (use_marks_file)
        {
            /// Append marks.
            size_t num_extra_marks = 0;
            String file_path_in_backup = joinBackupPath(data_path_in_backup, fileName(marks_file_path));
            if (!backup->fileExists(file_path_in_backup))
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", file_path_in_backup);

            size_t file_size = backup->getFileSize(file_path_in_backup);
            if (file_size % (num_data_files * sizeof(Mark)) != 0)
                throw Exception(ErrorCodes::SIZES_OF_MARKS_FILES_ARE_INCONSISTENT, "Size of marks file is inconsistent");

            num_extra_marks = file_size / (num_data_files * sizeof(Mark));

            size_t num_marks = data_files[0].marks.size();
            for (auto & data_file : data_files)
                data_file.marks.reserve(num_marks + num_extra_marks);

            std::vector<size_t> old_data_sizes;
            std::vector<size_t> old_num_rows;
            old_data_sizes.resize(num_data_files);
            old_num_rows.resize(num_data_files);
            for (size_t i = 0; i != num_data_files; ++i)
            {
                old_data_sizes[i] = file_checker.getFileSize(data_files[i].path);
                old_num_rows[i] = num_marks ? data_files[i].marks[num_marks - 1].rows : 0;
            }

            auto marks_rb = backup->readFile(file_path_in_backup);

            for (size_t i = 0; i != num_extra_marks; ++i)
            {
                for (size_t j = 0; j != num_data_files; ++j)
                {
                    Mark mark{};
                    mark.read(*marks_rb);
                    mark.rows += old_num_rows[j];     /// Adjust the number of rows.
                    mark.offset += old_data_sizes[j]; /// Adjust the offset.
                    data_files[j].marks.push_back(mark);
                }
            }
        }

        /// Finish writing.
        saveMarksAndFileSizes(lock);
        updateTotalRows(lock);
    }
    catch (...)
    {
        /// Rollback partial writes.
        file_checker.repair();
        removeUnsavedMarks(lock);
        throw;
    }
}

ReadFromStorageLogStep::ReadFromStorageLogStep(
        const Names & column_names_,
        ContextPtr local_context_,
        std::shared_ptr<StorageLog> storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        size_t max_block_size_,
        size_t num_streams_
)
    : ISourceStep(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(column_names_)))
    , column_names(column_names_)
    , local_context(local_context_)
    , storage(std::move(storage_))
    , storage_snapshot(storage_snapshot_)
    , max_block_size(max_block_size_)
    , num_streams(num_streams_)
{
}

void ReadFromStorageLogStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/)
{
    auto pipe = storage->createReadingPipe(column_names, local_context, storage_snapshot, max_block_size, num_streams);
    pipeline.init(std::move(pipe));
}

void registerStorageLog(StorageFactory & factory);
void registerStorageLog(StorageFactory & factory)
{
    StorageFactory::StorageFeatures features{
        .supports_settings = true,
        .has_builtin_setting_fn = StorageLogSettings::hasBuiltin,
        .stores_data_on_disk = true,
        .supports_temporary = true,
    };

    auto create_fn = [](const StorageFactory::Arguments & args)
    {
        auto component_guard = Coordination::setCurrentComponent("registerStorageLog");
        checkStorageSettingNames(args);
        if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()))
            checkNoQuantizedCodec(args.columns.getAll(), args.engine_name);

        if (!args.engine_args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Engine {} doesn't support any arguments ({} given)",
                args.engine_name, args.engine_args.size());

        String disk_name = getDiskName(*args.storage_def, args.getContext());
        DiskPtr disk = args.getDisk(disk_name);

        return std::make_shared<StorageLog>(
            args.engine_name,
            disk,
            args.relative_data_path,
            args.table_id,
            args.columns,
            args.constraints,
            args.comment,
            args.mode,
            args.getContext());
    };

    factory.registerStorage("Log", create_fn, SecretArgumentsSpec{}, features, Documentation{
        .description = R"DOCS_MD(
# Log table engine

<CloudNotSupportedBadge/>

The engine belongs to the family of `Log` engines. See the common properties of `Log` engines and their differences in the [Log Engine Family](/reference/engines/table-engines/log-family/index) article.

`Log` differs from [TinyLog](/reference/engines/table-engines/log-family/tinylog) in that a small file of "marks" resides with the column files. These marks are written on every data block and contain offsets that indicate where to start reading the file in order to skip the specified number of rows. This makes it possible to read table data in multiple threads.
For concurrent data access, the read operations can be performed simultaneously, while write operations block reads and each other.
The `Log` engine does not support indexes. Similarly, if writing to a table failed, the table is broken, and reading from it returns an error. The `Log` engine is appropriate for temporary data, write-once tables, and for testing or demonstration purposes.

## Creating a table {#table_engines-log-creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    column1_name [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    column2_name [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = Log
```

See the detailed description of the [CREATE TABLE](/reference/statements/create/table) query.

## Writing the data {#table_engines-log-writing-the-data}

The `Log` engine efficiently stores data by writing each column to its own file.  For every table, the Log engine writes the following files to the specified storage path:

- `<column>.bin`: A data file for each column, containing the serialized and compressed data.
`__marks.mrk`: A marks file, storing offsets and row counts for each data block inserted. Marks are used to facilitate efficient query execution by allowing the engine to skip irrelevant data blocks during reads.

### Writing process {#writing-process}

When data is written to a `Log` table:

1.    Data is serialized and compressed into blocks.
2.    For each column, the compressed data is appended to its respective `<column>.bin` file.
3.    Corresponding entries are added to the `__marks.mrk` file to record the offset and row count of the newly inserted data.

## Reading the data {#table_engines-log-reading-the-data}

The file with marks allows ClickHouse to parallelize the reading of data. This means that a `SELECT` query returns rows in an unpredictable order. Use the `ORDER BY` clause to sort rows.

## Example of use {#table_engines-log-example-of-use}

Creating a table:

```sql
CREATE TABLE log_table
(
    timestamp DateTime,
    message_type String,
    message String
)
ENGINE = Log
```

Inserting data:

```sql
INSERT INTO log_table VALUES (now(),'REGULAR','The first regular message')
INSERT INTO log_table VALUES (now(),'REGULAR','The second regular message'),(now(),'WARNING','The first warning message')
```

We used two `INSERT` queries to create two data blocks inside the `<column>.bin` files.

ClickHouse uses multiple threads when selecting data. Each thread reads a separate data block and returns resulting rows independently as it finishes. As a result, the order of blocks of rows in the output may not match the order of the same blocks in the input. For example:

```sql
SELECT * FROM log_table
```

```text
┌───────────timestamp─┬─message_type─┬─message────────────────────┐
│ 2019-01-18 14:27:32 │ REGULAR      │ The second regular message │
│ 2019-01-18 14:34:53 │ WARNING      │ The first warning message  │
└─────────────────────┴──────────────┴────────────────────────────┘
┌───────────timestamp─┬─message_type─┬─message───────────────────┐
│ 2019-01-18 14:23:43 │ REGULAR      │ The first regular message │
└─────────────────────┴──────────────┴───────────────────────────┘
```

Sorting the results (ascending order by default):

```sql
SELECT * FROM log_table ORDER BY timestamp
```

```text
┌───────────timestamp─┬─message_type─┬─message────────────────────┐
│ 2019-01-18 14:23:43 │ REGULAR      │ The first regular message  │
│ 2019-01-18 14:27:32 │ REGULAR      │ The second regular message │
│ 2019-01-18 14:34:53 │ WARNING      │ The first warning message  │
└─────────────────────┴──────────────┴────────────────────────────┘
```
)DOCS_MD",
        .syntax = "ENGINE = Log",
        .related = {"TinyLog", "StripeLog"}});

    factory.registerStorage("TinyLog", create_fn, SecretArgumentsSpec{}, features, Documentation{
        .description = R"DOCS_MD(
# TinyLog table engine

<CloudNotSupportedBadge/>

The engine belongs to the log engine family. See [Log Engine Family](/reference/engines/table-engines/log-family/index) for common properties of log engines and their differences.

This table engine is typically used with the write-once method: write data one time, then read it as many times as necessary. For example, you can use `TinyLog`-type tables for intermediary data that is processed in small batches. Note that storing data in a large number of small tables is inefficient.

Queries are executed in a single stream. In other words, this engine is intended for relatively small tables (up to about 1,000,000 rows). It makes sense to use this table engine if you have many small tables, since it's simpler than the [Log](/reference/engines/table-engines/log-family/log) engine (fewer files need to be opened).

## Characteristics {#characteristics}

- **Simpler Structure**: Unlike the Log engine, TinyLog does not use mark files. This reduces complexity but also limits performance optimizations for large datasets.
- **Single Stream Queries**: Queries on TinyLog tables are executed in a single stream, making it suitable for relatively small tables, typically up to 1,000,000 rows.
- **Efficient for Small Table**: The simplicity of the TinyLog engine makes it advantageous when managing many small tables, as it requires fewer file operations compared to the Log engine.

Unlike the Log engine, TinyLog does not use mark files. This reduces complexity but also limits performance optimizations for larger datasets.

## Creating a table {#table_engines-tinylog-creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    column1_name [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    column2_name [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = TinyLog
```

See the detailed description of the [CREATE TABLE](/reference/statements/create/table) query.

## Writing the data {#table_engines-tinylog-writing-the-data}

The `TinyLog` engine stores all the columns in one file. For each `INSERT` query, ClickHouse appends the data block to the end of a table file, writing columns one by one.

For each table ClickHouse writes the files:

- `<column>.bin`: A data file for each column, containing the serialized and compressed data.

The `TinyLog` engine does not support the `ALTER UPDATE` and `ALTER DELETE` operations.

## Example of use {#table_engines-tinylog-example-of-use}

Creating a table:

```sql
CREATE TABLE tiny_log_table
(
    timestamp DateTime,
    message_type String,
    message String
)
ENGINE = TinyLog
```

Inserting data:

```sql
INSERT INTO tiny_log_table VALUES (now(),'REGULAR','The first regular message')
INSERT INTO tiny_log_table VALUES (now(),'REGULAR','The second regular message'),(now(),'WARNING','The first warning message')
```

We used two `INSERT` queries to create two data blocks inside the `<column>.bin` files.

ClickHouse uses a single stream selecting data. As a result, the order of blocks of rows in the output matches the order of the same blocks in the input. For example:

```sql
SELECT * FROM tiny_log_table
```

```text
┌───────────timestamp─┬─message_type─┬─message────────────────────┐
│ 2024-12-10 13:11:58 │ REGULAR      │ The first regular message  │
│ 2024-12-10 13:12:12 │ REGULAR      │ The second regular message │
│ 2024-12-10 13:12:12 │ WARNING      │ The first warning message  │
└─────────────────────┴──────────────┴────────────────────────────┘
```
)DOCS_MD",
        .syntax = "ENGINE = TinyLog",
        .related = {"Log", "StripeLog"}});
}

}
