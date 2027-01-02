#include <base/pathToString.h>
#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeTreeDataPartWide.h>
#include <Storages/MergeTree/MergeTreeReaderWide.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterWide.h>
#include <Storages/MergeTree/IMergeTreeDataPartWriter.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityConstant.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationCompactNullMap.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>
#include <Core/NamesAndTypes.h>
#include <Common/CurrentThread.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool use_streaming_marks_compression;
}

namespace ErrorCodes
{
    extern const int NO_FILE_IN_DATA_PART;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
    extern const int LOGICAL_ERROR;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_index_granularity_compression;
    extern const MergeTreeSettingsMergeTreeObjectSerializationVersion object_serialization_version;
    extern const MergeTreeSettingsMergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_buckets_for_wide_part;
}

namespace
{

/// The number of bytes that each row of a column takes in a stream at least, or 0 if it is not known.
/// Only the streams with one value per row of the column count, so the path may only go through `Nullable`.
size_t getMinBytesPerRowOfStream(const DataTypePtr & type, const ISerialization::SubstreamPath & substream_path)
{
    for (size_t i = 0; i < substream_path.size(); ++i)
    {
        auto substream_type = substream_path[i].type;
        bool is_last = i + 1 == substream_path.size();
        if (is_last && substream_type == ISerialization::Substream::NullMap)
        {
            /// The compact null map takes a few bytes per granule if the granule has no NULLs or only NULLs.
            const auto * serialization = substream_path[i].data.serialization.get();
            if (const auto * named = typeid_cast<const SerializationNamed *>(serialization))
                serialization = named->getNested().get();
            if (typeid_cast<const SerializationCompactNullMap *>(serialization))
                return 0;
            return sizeof(UInt8);
        }
        if (is_last && substream_type == ISerialization::Substream::ArraySizes)
            return sizeof(UInt64);
        if (substream_type != ISerialization::Substream::NullableElements && substream_type != ISerialization::Substream::Regular)
            return 0;
    }

    auto nested_type = removeNullable(type);
    if (nested_type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return nested_type->getSizeOfValueInMemory();
    return 0;
}

}

MergeTreeDataPartWide::MergeTreeDataPartWide(
    const MergeTreeData & storage_,
    const MergeTreeSettings & storage_settings,
    const String & name_,
    const MergeTreePartInfo & info_,
    const MutableDataPartStoragePtr & data_part_storage_,
    const IMergeTreeDataPart * parent_part_,
    PartDirIntent intent,
    bool persist_version_metadata)
    : IMergeTreeDataPart(
        storage_, storage_settings, name_, info_, data_part_storage_, Type::Wide, parent_part_, intent, persist_version_metadata)
{
}

Strings MergeTreeDataPartWide::getPreferredFileOrder() const
{
    Strings preferred_order = getCommonMetadataFiles();

    /// Files for partition key columns MinMax indices
    preferred_order.append_range(getMinMaxIndex()->getProbablyWrittenFiles(*this));

    /// First column's marks file is used for loadIndexGranularity, so it is better to have it first.
    const auto & part_columns = getColumns();
    auto first_column_file = getFirstFileNameForColumn(part_columns.front());
    if (first_column_file)
        preferred_order.push_back(*first_column_file + getMarksFileExtension());

    preferred_order.push_back("primary" + getIndexExtension(true));
    preferred_order.push_back("primary" + getIndexExtension(false));

    /// Files with statistics. Statistics are written as separate files
    /// in packed parts to avoid double bufferization in packed archive.
    /// Move statistics files before marks and data files.
    for (const auto & [filename, _] : checksums.files)
    {
        if (filename.ends_with(STATS_FILE_SUFFIX))
            preferred_order.push_back(filename);
    }

    /// Move all marks for the rest of columns before all data files.
    for (auto column_it = std::next(part_columns.begin()); column_it != part_columns.end(); ++column_it)
    {
        auto column_file = getFirstFileNameForColumn(*column_it);
        if (column_file)
            preferred_order.push_back(*column_file + getMarksFileExtension());
    }

    /// Files for projection columns
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    for (const auto & projection : metadata_snapshot->getProjections())
    {
        for (const String & name : projection.sample_block.getNames())
            preferred_order.push_back(escapeForFileName(name) + getMarksFileExtension());
    }

    return preferred_order;
}

MergeTreeReaderPtr createMergeTreeReaderWide(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns_to_read,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback);

MergeTreeReaderPtr createMergeTreeReaderWide(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns_to_read,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback)
{
    return std::make_unique<MergeTreeReaderWide>(
        read_info,
        columns_to_read,
        virtual_fields,
        storage_snapshot,
        storage_settings,
        uncompressed_cache,
        columns_cache,
        mark_cache,
        deserialization_prefixes_cache,
        mark_ranges,
        reader_settings,
        avg_value_size_hints,
        profile_callback,
        CLOCK_MONOTONIC_COARSE);
}

MergeTreeDataPartWriterPtr createMergeTreeDataPartWideWriter(
    const String & data_part_name_,
    const String & logger_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
    const String & marks_file_extension_,
    const CompressionCodecPtr & default_codec_,
    const MergeTreeWriterSettings & writer_settings,
    MergeTreeIndexGranularityPtr computed_index_granularity,
    WrittenOffsetSubstreams * written_offset_substreams);
MergeTreeDataPartWriterPtr createMergeTreeDataPartWideWriter(
    const String & data_part_name_,
    const String & logger_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
    const String & marks_file_extension_,
    const CompressionCodecPtr & default_codec_,
    const MergeTreeWriterSettings & writer_settings,
    MergeTreeIndexGranularityPtr computed_index_granularity,
    WrittenOffsetSubstreams * written_offset_substreams)
{
    return std::make_unique<MergeTreeDataPartWriterWide>(
        data_part_name_, logger_name_, serializations_, data_part_storage_,
        index_granularity_info_, storage_settings_, columns_list,
        metadata_snapshot, indices_to_recalc,
        marks_file_extension_,
        default_codec_, writer_settings, std::move(computed_index_granularity),
        written_offset_substreams);
}

void MergeTreeDataPartWide::addStreamToColumnSize(const String & stream_name, ColumnSize & size) const
{
    auto bin_checksum = checksums.files.find(stream_name + ".bin");
    if (bin_checksum != checksums.files.end())
    {
        size.data_compressed += bin_checksum->second.file_size;
        size.data_uncompressed += bin_checksum->second.uncompressed_size;
    }

    auto mrk_checksum = checksums.files.find(stream_name + getMarksFileExtension());
    if (mrk_checksum != checksums.files.end())
        size.marks += mrk_checksum->second.file_size;
}

/// Takes into account the fact that several columns can e.g. share their .size substreams.
/// When calculating totals these should be counted only once.
ColumnSize MergeTreeDataPartWide::getColumnSizeImpl(
    const NameAndTypePair & column, std::unordered_set<String> * processed_substreams) const
{
    ColumnSize size;
    if (checksums.empty())
        return size;

    if (column.type->hasDynamicSubcolumns() && !getColumnsSubstreams().empty())
    {
        auto column_position = getColumnPosition(column.name);
        if (!column_position)
            return size;

        const auto & substreams = getColumnsSubstreams().getColumnSubstreams(*column_position);
        for (const auto & substream : substreams)
        {
            if (auto stream_name = IMergeTreeDataPart::getStreamNameOrHash(substream, DATA_FILE_EXTENSION, checksums))
                addStreamToColumnSize(*stream_name, size);
        }
    }
    else
    {
        getSerialization(column.name)->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
        {
            auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(column, substream_path, DATA_FILE_EXTENSION, checksums, storage.getSettings());

            if (!stream_name)
                return;

            if (processed_substreams && !processed_substreams->insert(*stream_name).second)
                return;

            addStreamToColumnSize(*stream_name, size);
        }, column.type, getColumnSample(column));
    }

    return size;
}


std::vector<SubcolumnStreamsPtr> MergeTreeDataPartWide::calculateSubcolumnStreams(const NamesAndTypesList & subcolumns) const
{
    if (checksums.empty() || isEmpty() || subcolumns.empty())
        return IMergeTreeDataPart::calculateSubcolumnStreams(subcolumns);

    /// Only the prefixes are read: no prefetches, but through the caches the query reads the part with.
    ReadSettings read_settings = getReadSettingsForMetadata();
    const ReadSettings query_read_settings = getReadSettings();
    read_settings.enable_filesystem_cache = query_read_settings.enable_filesystem_cache;
    read_settings.read_through_distributed_cache = query_read_settings.read_through_distributed_cache;

    /// One reader for all of them, so a prefix the sub-columns share is read once.
    auto streams = getListOfStreamsForColumns(subcolumns, read_settings);
    std::vector<SubcolumnStreamsPtr> result;
    result.reserve(subcolumns.size());
    for (const auto & subcolumn : subcolumns)
    {
        auto subcolumn_streams = std::make_shared<SubcolumnStreams>();
        subcolumn_streams->streams = std::move(streams[subcolumn.name]);
        std::unordered_set<String> counted_files;
        for (const auto & stream : subcolumn_streams->streams)
            addStreamWithSizeHintToColumnSize(stream, subcolumn_streams->size, counted_files);
        result.push_back(std::move(subcolumn_streams));
    }

    return result;
}

bool MergeTreeDataPartWide::canCalculateSubcolumnSizeFromMemory(const NameAndTypePair & subcolumn) const
{
    /// As calculateSubcolumnStreams, whose reader reads files only for the prefixes.
    return checksums.empty() || isEmpty() || !MergeTreeReaderWide::streamsDependOnPrefixes(subcolumn, getSerializationInfos());
}

ColumnSize MergeTreeDataPartWide::calculateTotalColumnsReadSize() const
{
    ColumnSize size;
    for (const auto & column : getColumns())
        size.add(getColumnReadSize(column));
    return size;
}

ColumnSize MergeTreeDataPartWide::calculateReadSizeOfColumns(const NamesAndTypesList & columns) const
{
    ColumnSize size;
    if (checksums.empty())
        return size;

    /// Not `getColumnSize`: it charges a stream that several columns share, such as the sizes of a `Nested`, to the first
    /// of them only, while a read of any of them touches it.
    std::unordered_set<String> counted_files;
    for (const auto & column : columns)
    {
        if (column.isSubcolumn())
        {
            auto streams = tryGetCachedSubcolumnStreams(column.name);
            if (!streams)
                streams = calculateSubcolumnStreams(NamesAndTypesList{column}).front();
            for (const auto & stream : streams->streams)
                addStreamWithSizeHintToColumnSize(stream, size, counted_files);
        }
        else if (!getParentPart() && rows_count != 0 && column.type->hasDynamicSubcolumns())
        {
            /// As in `calculateColumnReadSize`: only the read streams, not a second representation of the data.
            for (const auto & [_, streams] : getListOfStreamsForColumns({column}, getReadSettingsForMetadata()))
                for (const auto & stream : streams)
                    addStreamWithSizeHintToColumnSize(stream, size, counted_files);
        }
        else
        {
            size.add(getColumnSizeImpl(column, &counted_files));
        }
    }

    return size;
}

ColumnSize MergeTreeDataPartWide::getColumnReadSize(const NameAndTypePair & column) const
{
    /// A column without dynamic subcolumns reads its whole on-disk size (see calculateColumnReadSize), which is already
    /// known, so there is nothing to cache.
    if (!column.type->hasDynamicSubcolumns())
        return getColumnSize(column.name);

    {
        std::lock_guard lock(columns_read_sizes_mutex);
        if (columns_read_sizes)
            if (auto it = columns_read_sizes->find(column.name); it != columns_read_sizes->end())
                return it->second;
    }

    /// Calculated outside the lock, since it may read the part's prefixes.
    auto size = calculateColumnReadSize(column);

    std::lock_guard lock(columns_read_sizes_mutex);
    if (!columns_read_sizes)
        columns_read_sizes = std::make_unique<std::map<String, ColumnSize>>();
    return columns_read_sizes->emplace(column.name, size).first->second;
}

ColumnSize MergeTreeDataPartWide::calculateColumnReadSize(const NameAndTypePair & column) const
{
    /// Only a column with dynamic subcolumns (`JSON`/`Dynamic`) can keep a second on-disk representation of its data
    /// that a read does not touch, so only such a column needs the reader to tell its read streams from the rest. Any
    /// other column's read size is its size on disk, without deserializing a prefix that would load a whole
    /// `LowCardinality` dictionary, say. The reader of getListOfStreamsForColumns is built on the table's metadata,
    /// which a projection part does not match; a part without rows has no prefixes to read.
    if (checksums.empty() || getParentPart() || rows_count == 0 || !column.type->hasDynamicSubcolumns())
        return getColumnSize(column.name);

    ColumnSize size;
    /// A file shared by streams of several subcolumns, such as the sizes of a Nested, counts once.
    std::unordered_set<String> counted_files;
    for (const auto & [_, streams] : getListOfStreamsForColumns({column}, getReadSettingsForMetadata()))
    {
        for (const auto & stream : streams)
            addStreamWithSizeHintToColumnSize(stream, size, counted_files);
    }

    return size;
}

void MergeTreeDataPartWide::addStreamWithSizeHintToColumnSize(
    const StreamWithSizeHint & stream, ColumnSize & size, std::unordered_set<String> & counted_files) const
{
    /// A hint is the column's share of a file it shares with others, and the hints of several views of one file add
    /// up; the file's marks, and a file without a hint, count once.
    const bool first_of_file = counted_files.insert(stream.name).second;
    if (stream.size_hint)
    {
        size.data_compressed += stream.size_hint->compressed;
        size.data_uncompressed += stream.size_hint->uncompressed;
        auto mrk_checksum = checksums.files.find(stream.name + getMarksFileExtension());
        if (first_of_file && mrk_checksum != checksums.files.end())
            size.marks += mrk_checksum->second.file_size;
    }
    else if (first_of_file)
    {
        addStreamToColumnSize(stream.name, size);
    }
}

void MergeTreeDataPartWide::loadIndexGranularityImpl(
    MergeTreeIndexGranularityPtr & index_granularity_ptr,
    MergeTreeIndexGranularityInfo & index_granularity_info_,
    const IDataPartStorage & data_part_storage_,
    const std::string & any_column_file_name,
    const MergeTreeSettings & storage_settings)
{
    index_granularity_info_.changeGranularityIfRequired(data_part_storage_);

    /// We can use any column, it doesn't matter
    std::string marks_file_path = index_granularity_info_.getMarksFilePath(any_column_file_name);
    if (!data_part_storage_.existsFile(marks_file_path))
        throw Exception(
            ErrorCodes::NO_FILE_IN_DATA_PART, "Marks file '{}' doesn't exist",
            pathToGenericString(fs::path(data_part_storage_.getFullPath()) / marks_file_path));

    size_t marks_file_size = data_part_storage_.getFileSize(marks_file_path);
    size_t fixed_granularity = index_granularity_info_.fixed_index_granularity;

    if (!index_granularity_info_.mark_type.adaptive && !index_granularity_info_.mark_type.compressed)
    {
        /// The most easy way - no need to read the file, everything is known from its size.
        size_t marks_count = marks_file_size / index_granularity_info_.getMarkSizeInBytes();
        index_granularity_ptr = std::make_shared<MergeTreeIndexGranularityConstant>(fixed_granularity, fixed_granularity, marks_count, false);
    }
    else
    {
        auto marks_file = data_part_storage_.readFile(marks_file_path, getReadSettings().adjustBufferSize(marks_file_size), marks_file_size);

        std::unique_ptr<ReadBuffer> marks_reader;
        if (!index_granularity_info_.mark_type.compressed)
            marks_reader = std::move(marks_file);
        else
            marks_reader = std::make_unique<CompressedReadBufferFromFile>(std::move(marks_file));

        size_t marks_count = 0;

        while (!marks_reader->eof())
        {
            MarkInCompressedFile mark{};
            size_t granularity = 0;

            readBinaryLittleEndian(mark.offset_in_compressed_file, *marks_reader);
            readBinaryLittleEndian(mark.offset_in_decompressed_block, *marks_reader);
            ++marks_count;

            if (index_granularity_info_.mark_type.adaptive)
            {
                readBinaryLittleEndian(granularity, *marks_reader);
                index_granularity_ptr->appendMark(granularity);
            }
        }

        if (!index_granularity_info_.mark_type.adaptive)
        {
            index_granularity_ptr = std::make_shared<MergeTreeIndexGranularityConstant>(fixed_granularity, fixed_granularity, marks_count, false);
        }
        else if (storage_settings[MergeTreeSetting::enable_index_granularity_compression])
        {
            if (auto new_granularity_ptr = index_granularity_ptr->optimize())
                index_granularity_ptr = std::move(new_granularity_ptr);
        }
    }
}

void MergeTreeDataPartWide::loadIndexGranularity()
{
    if (getColumns().empty())
        throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No columns in part {}", name);

    auto any_column_filename = getFirstFileNameForColumn(getColumns().front());
    if (!any_column_filename)
        throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
            "There are no files for column {} in part {}",
            getColumns().front().name, getDataPartStorage().getFullPath());

    loadIndexGranularityImpl(index_granularity, index_granularity_info, getDataPartStorage(), *any_column_filename, *storage.getSettings());
}

void MergeTreeDataPartWide::loadMarksToCache(const Names & column_names, MarkCache * mark_cache) const
{
    if (column_names.empty() || !mark_cache)
        return;

    std::vector<std::unique_ptr<MergeTreeMarksLoader>> loaders;

    auto context = storage.getContext();
    auto read_settings = context->getReadSettings();
    auto info_for_read = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), std::make_shared<AlterConversions>());

    LOG_TEST(getLogger("MergeTreeDataPartWide"), "Loading marks into mark cache for columns {} of part {}", toString(column_names), name);

    for (const auto & column_name : column_names)
    {
        forEachExistingStreamOfColumn(column_name, [&](const String & stream_name)
        {
            loaders.emplace_back(std::make_unique<MergeTreeMarksLoader>(
                info_for_read,
                mark_cache,
                index_granularity_info.getMarksFilePath(stream_name),
                index_granularity->getMarksCount(),
                index_granularity_info,
                /*save_marks_in_cache=*/ true,
                read_settings,
                /*load_marks_threadpool=*/ nullptr,
                /*num_columns_in_mark=*/ 1,
                context->getSettingsRef()[Setting::use_streaming_marks_compression],
                /*decode_all_marks=*/ true));

            loaders.back()->startAsyncLoad();
        });
    }

    for (auto & loader : loaders)
        loader->loadMarks();
}

void MergeTreeDataPartWide::removeMarksFromCache(MarkCache * mark_cache) const
{
    if (!mark_cache)
        return;

    for (const auto & column : getColumns())
    {
        forEachExistingStreamOfColumn(column.name, [&](const String & stream_name)
        {
            auto mark_path = index_granularity_info.getMarksFilePath(stream_name);
            auto key = MarkCache::hash(getDataPartStorage().getDiskName() + ":" + (fs::path(getRelativePathOfActivePart()) / mark_path).string());
            mark_cache->remove(key);
        });
    }

    removeRegisteredMarksFromCache(mark_cache);
}

void MergeTreeDataPartWide::forEachExistingStreamOfColumn(
    const String & column_name, const std::function<void(const String & stream_name)> & callback) const
{
    if (const auto * substreams = getColumnsSubstreams().tryGetColumnSubstreams(column_name))
    {
        for (const auto & substream : *substreams)
            if (auto stream_name = getStreamNameOrHash(substream, DATA_FILE_EXTENSION, checksums))
                callback(*stream_name);
        return;
    }

    auto serialization = tryGetSerialization(column_name);
    if (!serialization)
        return;

    serialization->enumerateStreams([&](const auto & subpath)
    {
        if (auto stream_name = getStreamNameForColumn(column_name, subpath, DATA_FILE_EXTENSION, checksums, storage.getSettings()))
            callback(*stream_name);
    });
}

bool MergeTreeDataPartWide::isStoredOnRemoteDisk() const
{
    return getDataPartStorage().isStoredOnRemoteDisk();
}

bool MergeTreeDataPartWide::isStoredOnReadonlyDisk() const
{
    return getDataPartStorage().isReadonly();
}

bool MergeTreeDataPartWide::isStoredOnRemoteDiskWithZeroCopySupport() const
{
    return getDataPartStorage().supportZeroCopyReplication();
}

MergeTreeDataPartWide::~MergeTreeDataPartWide()
{
    try
    {
        removeIfNeeded();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void MergeTreeDataPartWide::doCheckConsistency(bool require_part_metadata) const
{
    std::string marks_file_extension = index_granularity_info.mark_type.getFileExtension();
    const auto & cols_substreams = getColumnsSubstreams();

    if (!checksums.empty())
    {
        if (require_part_metadata)
        {
            if (!cols_substreams.empty())
            {
                /// Use columns_substreams.txt as the source of truth for substream file names.
                /// This is more reliable than enumerateStreams for types with dynamic structure (JSON, Dynamic)
                /// because enumerateStreams requires deserialization state to correctly enumerate dynamic substreams.
                size_t col_idx = 0;
                for (const auto & name_type : getColumns())
                {
                    const auto & substreams = cols_substreams.getColumnSubstreams(col_idx);
                    for (const auto & substream : substreams)
                    {
                        auto stream_name = getStreamNameOrHash(substream, DATA_FILE_EXTENSION, checksums);
                        if (!stream_name)
                            throw Exception(
                                ErrorCodes::NO_FILE_IN_DATA_PART,
                                "No stream ({}{}) file checksum for column {} (substream {}) in part {}",
                                substream,
                                DATA_FILE_EXTENSION,
                                name_type.name,
                                substream,
                                getDataPartStorage().getFullPath());

                        auto mrk_file_name = *stream_name + marks_file_extension;
                        if (!checksums.files.contains(mrk_file_name))
                            throw Exception(
                                ErrorCodes::NO_FILE_IN_DATA_PART,
                                "No {} file checksum for column {} in part {}",
                                mrk_file_name, name_type.name, getDataPartStorage().getFullPath());
                    }
                    ++col_idx;
                }
            }
            else
            {
                /// Fallback for old parts without columns_substreams.txt.
                /// Don't enumerate dynamic streams because we don't have the proper deserialization state,
                /// so enumerateStreams may produce incorrect stream names for types with dynamic structure.
                /// Dynamic stream files will still be verified by the subsequent directory-level check
                /// against checksums.txt.
                ISerialization::EnumerateStreamsSettings settings;
                settings.enumerate_dynamic_streams = false;
                for (const auto & name_type : getColumns())
                {
                    auto serialization = getSerialization(name_type.name);
                    auto data = ISerialization::SubstreamData(serialization).withType(name_type.type);
                    serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & substream_path)
                    {
                        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                            return;

                        auto stream_name = getStreamNameForColumn(name_type, substream_path, DATA_FILE_EXTENSION, checksums, storage.getSettings());
                        if (!stream_name)
                            throw Exception(
                                ErrorCodes::NO_FILE_IN_DATA_PART,
                                "No stream ({}{}) file checksum for column {} in part {}",
                                ISerialization::getFileNameForStream(name_type, substream_path, ISerialization::StreamFileNameSettings(*storage.getSettings())),
                                DATA_FILE_EXTENSION,
                                name_type.name,
                                getDataPartStorage().getFullPath());

                        auto mrk_file_name = *stream_name + marks_file_extension;
                        if (!checksums.files.contains(mrk_file_name))
                            throw Exception(
                                ErrorCodes::NO_FILE_IN_DATA_PART,
                                "No {} file checksum for column {} in part {}",
                                mrk_file_name, name_type.name, getDataPartStorage().getFullPath());
                    }, data);
                }
            }
        }
    }

    /// Checksums regenerated from the files on disk by `loadChecksums` describe those files as they are,
    /// so they cannot vouch for a marks file torn by a crash: check the shape of the marks files directly
    /// in that case too, as when there are no checksums at all.
    if (!hasTrustworthyChecksums())
    {
        /// The marks alone do not prove that the data is there: a stream whose `.bin` file is gone entirely
        /// still has intact marks. Checksums regenerated from the files on disk would not notice it either.
        auto check_data_file_exists = [&](const String & stream_name)
        {
            auto data_file_name = stream_name + DATA_FILE_EXTENSION;
            if (!getDataPartStorage().existsFile(data_file_name))
                throw Exception(
                    ErrorCodes::NO_FILE_IN_DATA_PART,
                    "Part {} is broken: no data file {} for marks file {}{}",
                    getDataPartStorage().getFullPath(),
                    data_file_name,
                    stream_name,
                    marks_file_extension);
        };

        /// Without a final mark (non-adaptive granularity) the marks tell only where the last granule starts.
        /// For the streams whose rows take a known number of bytes at least, check that the last granule has them.
        std::unordered_map<String, size_t> min_bytes_per_row_of_streams;
        if (!index_granularity->hasFinalMark())
        {
            ISerialization::EnumerateStreamsSettings settings;
            settings.enumerate_dynamic_streams = false;
            for (const auto & name_type : getColumns())
            {
                auto serialization = getSerialization(name_type.name);
                auto data = ISerialization::SubstreamData(serialization).withType(name_type.type);
                serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & substream_path)
                {
                    size_t min_bytes_per_row = getMinBytesPerRowOfStream(name_type.type, substream_path);
                    if (!min_bytes_per_row)
                        return;

                    auto stream_name = getStreamNameForColumn(name_type, substream_path, marks_file_extension, getDataPartStorage(), storage.getSettings());
                    if (stream_name)
                        min_bytes_per_row_of_streams.emplace(*stream_name, min_bytes_per_row);
                }, data);
            }
        }

        auto get_min_bytes_per_row = [&](const String & stream_name) -> size_t
        {
            auto it = min_bytes_per_row_of_streams.find(stream_name);
            return it == min_bytes_per_row_of_streams.end() ? 0 : it->second;
        };

        if (!cols_substreams.empty())
        {
            /// Use columns_substreams.txt as the source of truth.
            std::optional<UInt64> marks_size;
            for (size_t col_idx = 0; col_idx != getColumns().size(); ++col_idx)
            {
                const auto & substreams = cols_substreams.getColumnSubstreams(col_idx);
                for (const auto & substream : substreams)
                {
                    auto stream_name = getStreamNameOrHash(substream, marks_file_extension, getDataPartStorage());
                    if (!stream_name)
                    {
                        /// Missing or regenerated checksums cannot tell that a marks file is gone. But
                        /// `columns_substreams.txt` names every substream the part was written with, and
                        /// each of them must have its marks.
                        throw Exception(
                            ErrorCodes::NO_FILE_IN_DATA_PART,
                            "Part {} is broken: no marks file ({}{}) for column {}",
                            getDataPartStorage().getFullPath(),
                            substream,
                            marks_file_extension,
                            getColumns().getNames()[col_idx]);
                    }

                    check_data_file_exists(*stream_name);

                    auto file_path = *stream_name + marks_file_extension;
                    UInt64 file_size = getDataPartStorage().getFileSize(file_path);

                    if (!file_size)
                        throw Exception(
                            ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                            "Part {} is broken: {} is empty.",
                            getDataPartStorage().getFullPath(),
                            pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / file_path));

                    /// Compressed marks of different streams compress to different sizes, so compare their
                    /// decompressed sizes. Reading them through also proves that each one is complete.
                    UInt64 marks_payload_size = index_granularity_info.mark_type.compressed ? readFile(file_path)->ignoreAll() : file_size;

                    if (!marks_size)
                        marks_size = marks_payload_size;
                    else if (marks_payload_size != *marks_size)
                        throw Exception(
                            ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                            "Part {} is broken: marks have different sizes.", getDataPartStorage().getFullPath());

                    checkDataFileCoversMarks(*stream_name + DATA_FILE_EXTENSION, file_path, /*num_columns_in_mark=*/ 1, get_min_bytes_per_row(*stream_name));
                }
            }
        }
        else
        {
            /// Fallback: check that all marks are nonempty and have the same size.
            std::optional<UInt64> marks_size;
            NameSet checked_marks_files;
            auto check_marks_file = [&](const String & stream_name)
            {
                auto file_path = stream_name + marks_file_extension;
                if (!checked_marks_files.insert(file_path).second)
                    return;

                UInt64 file_size = getDataPartStorage().getFileSize(file_path);

                if (!file_size)
                    throw Exception(
                        ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                        "Part {} is broken: {} is empty.",
                        getDataPartStorage().getFullPath(),
                        pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / file_path));

                /// Compressed marks of different streams compress to different sizes, so compare their
                /// decompressed sizes. Reading them through also proves that each one is complete.
                UInt64 marks_payload_size = index_granularity_info.mark_type.compressed ? readFile(file_path)->ignoreAll() : file_size;

                if (!marks_size)
                    marks_size = marks_payload_size;
                else if (marks_payload_size != *marks_size)
                    throw Exception(
                        ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                        "Part {} is broken: marks have different sizes.", getDataPartStorage().getFullPath());

                checkDataFileCoversMarks(stream_name + DATA_FILE_EXTENSION, file_path, /*num_columns_in_mark=*/ 1, get_min_bytes_per_row(stream_name));
            };

            /// Dynamic streams are not enumerated here, so a sample column with the dynamic structure is not
            /// needed. Reading one would not work anyway: the reader looks the streams up in the checksums,
            /// which are empty for parts of very old formats.
            ISerialization::EnumerateStreamsSettings settings;
            settings.enumerate_dynamic_streams = false;
            for (const auto & name_type : getColumns())
            {
                auto serialization = getSerialization(name_type.name);
                auto data = ISerialization::SubstreamData(serialization).withType(name_type.type);
                serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & substream_path)
                {
                    auto stream_name = getStreamNameForColumn(name_type, substream_path, marks_file_extension, getDataPartStorage(), storage.getSettings());

                    /// Missing file is Ok for case when new column was added.
                    if (!stream_name)
                        return;

                    check_data_file_exists(*stream_name);
                    check_marks_file(*stream_name);
                }, data);
            }

            /// Dynamic streams (`JSON`, `Dynamic`) cannot be enumerated without the deserialization state,
            /// so check every stream found in the part directory, in both directions: a marks file that is
            /// gone entirely leaves its `.bin` peer behind, and a data file that is gone leaves its marks.
            /// Skip indices have marks without `.bin` files, so their files are left out.
            NameSet file_names;
            for (auto it = getDataPartStorage().iterate(); it->isValid(); it->next())
                file_names.insert(it->name());

            for (const auto & file_name : file_names)
            {
                if (file_name.starts_with(SKIP_INDEX_FILE_PREFIX))
                    continue;

                if (file_name.ends_with(marks_file_extension))
                {
                    String data_file_name = file_name.substr(0, file_name.size() - marks_file_extension.size()) + DATA_FILE_EXTENSION;
                    if (!file_names.contains(data_file_name))
                        throw Exception(
                            ErrorCodes::NO_FILE_IN_DATA_PART,
                            "Part {} is broken: no data file {} for marks file {}",
                            getDataPartStorage().getFullPath(),
                            data_file_name,
                            file_name);
                    continue;
                }

                if (!file_name.ends_with(DATA_FILE_EXTENSION))
                    continue;

                String stream_name = file_name.substr(0, file_name.size() - strlen(DATA_FILE_EXTENSION));
                String marks_file_name = stream_name + marks_file_extension;
                if (!file_names.contains(marks_file_name))
                    throw Exception(
                        ErrorCodes::NO_FILE_IN_DATA_PART,
                        "Part {} is broken: no marks file {} for data file {}",
                        getDataPartStorage().getFullPath(),
                        marks_file_name,
                        file_name);

                check_marks_file(stream_name);
            }
        }
    }
}

bool MergeTreeDataPartWide::hasColumnFiles(const NameAndTypePair & column) const
{
    auto serialization = tryGetSerialization(column.name);
    if (!serialization)
        return false;
    auto marks_file_extension = index_granularity_info.mark_type.getFileExtension();

    auto has_stream = [&](const ISerialization::SubstreamPath & substream_path)
    {
        auto stream_name = getStreamNameForColumn(column, substream_path, DATA_FILE_EXTENSION, checksums, storage.getSettings());
        return stream_name && checksums.files.contains(*stream_name + marks_file_extension);
    };

    /// Lets the serialization skip streams the part lacks by design, e.g. a variant appended to the type.
    ISerialization::EnumerateStreamsSettings settings;
    settings.check_stream_exists_callback = has_stream;

    bool res = true;
    serialization->enumerateStreams(settings, [&](const ISerialization::SubstreamPath & substream_path)
    {
        /// Don't check streams for ephemeral subcolumns that don't store any real data.
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return;

        if (!has_stream(substream_path))
            res = false;
    }, ISerialization::SubstreamData(serialization));

    return res;
}

std::optional<time_t> MergeTreeDataPartWide::getColumnModificationTime(const String & column_name) const
{
    try
    {
        auto stream_name = getStreamNameOrHash(column_name, DATA_FILE_EXTENSION, checksums);
        if (!stream_name)
            return {};

        return getDataPartStorage().getFileLastModified(*stream_name + DATA_FILE_EXTENSION).epochTime();
    }
    catch (const fs::filesystem_error &)
    {
        return {};
    }
}

std::optional<String> MergeTreeDataPartWide::getFirstFileNameForColumn(const NameAndTypePair & column) const
{
    const auto & part_columns_substreams = getColumnsSubstreams();
    if (!part_columns_substreams.empty())
    {
        const auto * substreams = part_columns_substreams.tryGetColumnSubstreams(column.name);
        if (!substreams || substreams->empty())
            return std::nullopt;

        /// This method may be called when checksums are not initialized yet.
        if (!checksums.empty())
            return getStreamNameOrHash((*substreams)[0], DATA_FILE_EXTENSION, checksums);

        return getStreamNameOrHash((*substreams)[0], DATA_FILE_EXTENSION, getDataPartStorage());
    }

    std::optional<String> filename;

    /// Fallback when serializations are not loaded yet (called from loadColumns()).
    SerializationPtr serialization = getSerializations().empty() ? column.type->getDefaultSerialization() : getSerialization(column.name);

    ISerialization::StreamFileNameSettings stream_settings(*storage.getSettings());
    ISerialization::StreamFileNameSettings unshared_settings = stream_settings;
    unshared_settings.share_nested_offsets = false;

    serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
    {
        if (filename.has_value())
            return;

        /// A stream whose name changes when offset sharing is turned off is named after the Nested
        /// table, so it exists as soon as any sibling has data and cannot witness this column.
        if (ISerialization::getFileNameForStream(column, substream_path, stream_settings)
            != ISerialization::getFileNameForStream(column, substream_path, unshared_settings))
            return;

        /// This method may be called when checksums are not initialized yet.
        if (!checksums.empty())
            filename = getStreamNameForColumn(column, substream_path, DATA_FILE_EXTENSION, checksums, storage.getSettings());
        else
            filename = getStreamNameForColumn(column, substream_path, DATA_FILE_EXTENSION, getDataPartStorage(), storage.getSettings());
    });

    return filename;
}

void MergeTreeDataPartWide::calculateEachColumnSizes(ColumnSizeByName & each_columns_size, ColumnSize & total_size) const
{
    std::unordered_set<String> processed_substreams;
    for (const auto & column : getColumns())
    {
        ColumnSize size = getColumnSizeImpl(column, &processed_substreams);
        each_columns_size[column.name] = size;
        total_size.add(size);

#ifndef NDEBUG
        /// Most trivial types
        if (rows_count != 0
            /// Skip columns that are declared in metadata but not actually persisted in this part.
            /// This can legitimately happen when concurrent ALTER ADD/DROP COLUMN and mutations
            /// produce a part where a column is in the columns list but has no data file.
            && size.data_uncompressed != 0
            && column.type->isValueRepresentedByNumber()
            && !column.type->haveSubtypes()
            && getSerialization(column.name)->getKindStack() == ISerialization::KindStack{ISerialization::Kind::DEFAULT})
        {
            size_t rows_in_column = size.data_uncompressed / column.type->getSizeOfValueInMemory();
            if (rows_in_column != rows_count)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Column {} has rows count {} according to size in memory "
                    "and size of single value, but data part {} has {} rows",
                    backQuote(column.name), rows_in_column, name, rows_count);
            }
        }
#endif
    }
}

std::unordered_map<String, std::vector<StreamWithSizeHint>> MergeTreeDataPartWide::getListOfStreamsForColumns(
    const NamesAndTypesList & cols, const ReadSettings & read_settings) const
{
    const auto metadata_ptr = storage.getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    StorageSnapshotPtr storage_snapshot_ptr = std::make_shared<StorageSnapshot>(storage, metadata_ptr);

    MergeTreeReaderSettings settings = MergeTreeReaderSettings::createFromSettings(read_settings);
    settings.can_read_part_without_marks = true;
    settings.read_only_column_sample = true;

    auto alter_conversions = std::make_shared<AlterConversions>();
    auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), alter_conversions);

    MergeTreeReaderPtr reader = createMergeTreeReaderWide(
        part_info,
        cols,
        storage_snapshot_ptr,
        storage.getSettings(),
        MarkRanges{MarkRange(0, getMarksCount())},
        /*virtual_fields=*/{},
        /*uncompressed_cache=*/{},
        /*columns_cache=*/nullptr,
        storage.getContext()->getMarkCache().get(),
        /*deserialization_prefixes_cache=*/nullptr,
        settings,
        ValueSizeMap{},
        ReadBufferFromFileBase::ProfileCallback{});

    auto & reader_wide = assert_cast<MergeTreeReaderWide &>(*reader);
    return reader_wide.getAllColumnsSubstreams();
}

}
