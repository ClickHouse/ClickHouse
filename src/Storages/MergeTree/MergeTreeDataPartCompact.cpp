#include <base/pathToString.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <DataTypes/NestedUtils.h>
#include <Storages/MergeTree/MergeTreeReaderCompactSingleBuffer.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterCompact.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>

#include <numeric>


namespace DB
{

namespace Setting
{
    extern const SettingsBool use_streaming_marks_compression;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int NO_FILE_IN_DATA_PART;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_index_granularity_compression;
}

MergeTreeDataPartCompact::MergeTreeDataPartCompact(
    const MergeTreeData & storage_,
    const MergeTreeSettings & storage_settings,
    const String & name_,
    const MergeTreePartInfo & info_,
    const MutableDataPartStoragePtr & data_part_storage_,
    const IMergeTreeDataPart * parent_part_,
    PartDirIntent intent,
    bool persist_version_metadata)
    : IMergeTreeDataPart(
        storage_, storage_settings, name_, info_, data_part_storage_, Type::Compact, parent_part_, intent, persist_version_metadata)
{
}

Strings MergeTreeDataPartCompact::getPreferredFileOrder() const
{
    Strings preferred_order = getCommonMetadataFiles();

    /// Files for partition key columns MinMax indices
    preferred_order.append_range(getMinMaxIndex()->getProbablyWrittenFiles(*this));

    /// Data marks file is used for loadIndexGranularity
    preferred_order.push_back(DATA_FILE_NAME + getMarksFileExtension());
    preferred_order.push_back("primary" + getIndexExtension(true));
    preferred_order.push_back("primary" + getIndexExtension(false));

    /// Files with statistics. Statistics are written as separate files
    /// in packed parts to avoid double bufferization in packed archive.
    for (const auto & [filename, _] : checksums.files)
    {
        if (filename.ends_with(STATS_FILE_SUFFIX))
            preferred_order.push_back(filename);
    }

    return preferred_order;
}

MergeTreeReaderPtr createMergeTreeReaderCompact(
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

MergeTreeReaderPtr createMergeTreeReaderCompact(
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
    return std::make_unique<MergeTreeReaderCompactSingleBuffer>(
        read_info, columns_to_read, virtual_fields,
        storage_snapshot, storage_settings, uncompressed_cache, columns_cache,
        mark_cache, deserialization_prefixes_cache, mark_ranges, reader_settings,
        avg_value_size_hints, profile_callback, CLOCK_MONOTONIC_COARSE);
}

MergeTreeDataPartWriterPtr createMergeTreeDataPartCompactWriter(
    const String & data_part_name_,
    const String & logger_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list,
    const ColumnPositions & column_positions,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
    const String & marks_file_extension_,
    const CompressionCodecPtr & default_codec_,
    const MergeTreeWriterSettings & writer_settings,
    MergeTreeIndexGranularityPtr computed_index_granularity);

MergeTreeDataPartWriterPtr createMergeTreeDataPartCompactWriter(
    const String & data_part_name_,
    const String & logger_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list,
    const ColumnPositions & column_positions,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
    const String & marks_file_extension_,
    const CompressionCodecPtr & default_codec_,
    const MergeTreeWriterSettings & writer_settings,
    MergeTreeIndexGranularityPtr computed_index_granularity)
{
    NamesAndTypesList ordered_columns_list;
    std::copy_if(columns_list.begin(), columns_list.end(), std::back_inserter(ordered_columns_list),
        [&column_positions](const auto & column) { return column_positions.contains(column.name); });

    /// Order of writing is important in compact format
    ordered_columns_list.sort([&column_positions](const auto & lhs, const auto & rhs)
        { return column_positions.at(lhs.name) < column_positions.at(rhs.name); });

    return std::make_unique<MergeTreeDataPartWriterCompact>(
        data_part_name_, logger_name_, serializations_, data_part_storage_,
        index_granularity_info_, storage_settings_, ordered_columns_list, metadata_snapshot,
        indices_to_recalc, marks_file_extension_,
        default_codec_, writer_settings, std::move(computed_index_granularity));
}


CompactPartColumnSizesFromMarks::CompactPartColumnSizesFromMarks(size_t num_columns) : sizes(num_columns)
{
}

void CompactPartColumnSizesFromMarks::addMark(
    std::optional<size_t> column, UInt64 offset_in_compressed_file, UInt64 offset_in_decompressed_block)
{
    /// Counted with an earlier mark: a stripe of granules may be written column by column.
    if (has_marks && offset_in_compressed_file < current_offset)
        return;

    if (has_marks && offset_in_compressed_file == current_offset)
    {
        /// At the start of the same block: the previous column wrote nothing.
        if (offset_in_decompressed_block == 0)
            current_column = column;
        else if (column != current_column)
            shares_blocks = true;
        return;
    }

    if (offset_in_decompressed_block != 0 && column != current_column)
        shares_blocks = true;

    if (current_column && *current_column < sizes.size())
        sizes[*current_column] += offset_in_compressed_file - current_offset;

    has_marks = true;
    current_column = column;
    current_offset = offset_in_compressed_file;
}

std::vector<UInt64> CompactPartColumnSizesFromMarks::finish(UInt64 data_file_size)
{
    addMark(std::nullopt, data_file_size, 0);
    if (shares_blocks || std::accumulate(sizes.begin(), sizes.end(), UInt64{0}) != data_file_size)
        return {};
    return std::move(sizes);
}

void MergeTreeDataPartCompact::calculateEachColumnSizes(ColumnSizeByName & /*each_columns_size*/, ColumnSize & total_size) const
{
    auto bin_checksum = checksums.files.find(DATA_FILE_NAME_WITH_EXTENSION);
    if (bin_checksum != checksums.files.end())
    {
        total_size.data_compressed += bin_checksum->second.file_size;
        total_size.data_uncompressed += bin_checksum->second.uncompressed_size;
    }

    auto mrk_checksum = checksums.files.find(DATA_FILE_NAME + getMarksFileExtension());
    if (mrk_checksum != checksums.files.end())
        total_size.marks += mrk_checksum->second.file_size;
}

ColumnSize MergeTreeDataPartCompact::getUnlistedColumnSize(const String & column_name) const
{
    auto position = getColumnPosition(column_name);
    if (!position || *position >= column_compressed_sizes.size())
        return {};
    return ColumnSize{.data_compressed = column_compressed_sizes[*position]};
}

std::vector<ColumnSize> MergeTreeDataPartCompact::calculateSubcolumnSizes(const NamesAndTypesList & subcolumns) const
{
    std::vector<ColumnSize> sizes;
    sizes.reserve(subcolumns.size());
    for (const auto & subcolumn : subcolumns)
        sizes.push_back(getColumnSize(subcolumn.getNameInStorage()));
    return sizes;
}

void MergeTreeDataPartCompact::setColumnCompressedSizes(const std::vector<std::pair<String, UInt64>> & sizes)
{
    std::vector<UInt64> new_sizes(getColumns().size());
    size_t columns_with_size = 0;
    for (const auto & [column_name, size] : sizes)
    {
        if (auto position = getColumnPosition(column_name); position && *position < new_sizes.size())
        {
            new_sizes[*position] = size;
            ++columns_with_size;
        }
    }

    if (columns_with_size == new_sizes.size())
        column_compressed_sizes = std::move(new_sizes);
    else
        column_compressed_sizes.clear();
}

void MergeTreeDataPartCompact::copyColumnCompressedSizes(const MergeTreeDataPartCompact & source)
{
    if (source.getColumns().size() == getColumns().size())
        column_compressed_sizes = source.column_compressed_sizes;
    else
        column_compressed_sizes.clear();
}

std::vector<std::optional<size_t>> MergeTreeDataPartCompact::getColumnOfEachMark() const
{
    const auto & columns = getColumns();
    std::vector<std::optional<size_t>> column_of_mark;
    if (!index_granularity_info.mark_type.with_substreams)
    {
        column_of_mark.reserve(columns.size());
        for (size_t position = 0; position < columns.size(); ++position)
            column_of_mark.emplace_back(position);
        return column_of_mark;
    }

    const auto & columns_substreams = getColumnsSubstreams();
    const auto substreams_columns = columns_substreams.getColumnNames();
    column_of_mark.reserve(columns_substreams.getTotalSubstreams());
    for (size_t i = 0; i < substreams_columns.size(); ++i)
        column_of_mark.insert(
            column_of_mark.end(), columns_substreams.getColumnSubstreams(i).size(), getColumnPosition(substreams_columns[i]));

    if (column_of_mark.size() != columns_substreams.getTotalSubstreams())
        return {};
    return column_of_mark;
}

void MergeTreeDataPartCompact::loadIndexGranularityImpl(
    MergeTreeIndexGranularityPtr & index_granularity_ptr,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    size_t marks_per_granule,
    const IDataPartStorage & data_part_storage_,
    const MergeTreeSettings & storage_settings,
    const std::vector<std::optional<size_t>> * column_of_mark,
    CompactPartColumnSizesFromMarks * column_sizes)
{
    if (!index_granularity_info_.mark_type.adaptive)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MergeTreeDataPartCompact cannot be created with non-adaptive granularity.");

    auto marks_file_path = index_granularity_info_.getMarksFilePath("data");

    std::unique_ptr<ReadBufferFromFileBase> buffer = data_part_storage_.readFileIfExists(marks_file_path, getReadSettings(), {});
    if (!buffer)
        throw Exception(
            ErrorCodes::NO_FILE_IN_DATA_PART,
            "Marks file '{}' doesn't exist",
            pathToGenericString(fs::path(data_part_storage_.getFullPath()) / marks_file_path));

    std::unique_ptr<ReadBuffer> marks_reader;
    bool marks_compressed = index_granularity_info_.mark_type.compressed;
    if (marks_compressed)
        marks_reader = std::make_unique<CompressedReadBufferFromFile>(std::move(buffer));
    else
        marks_reader = std::move(buffer);

    chassert(!column_sizes || (column_of_mark && column_of_mark->size() == marks_per_granule));
    while (!marks_reader->eof())
    {
        if (column_sizes)
        {
            for (size_t i = 0; i < marks_per_granule; ++i)
            {
                UInt64 offset_in_compressed_file = 0;
                UInt64 offset_in_decompressed_block = 0;
                readBinaryLittleEndian(offset_in_compressed_file, *marks_reader);
                readBinaryLittleEndian(offset_in_decompressed_block, *marks_reader);
                column_sizes->addMark((*column_of_mark)[i], offset_in_compressed_file, offset_in_decompressed_block);
            }
        }
        else
        {
            marks_reader->ignore(marks_per_granule * sizeof(MarkInCompressedFile));
        }
        size_t granularity = 0;
        readBinaryLittleEndian(granularity, *marks_reader);
        index_granularity_ptr->appendMark(granularity);
    }

    if (storage_settings[MergeTreeSetting::enable_index_granularity_compression])
    {
        if (auto new_granularity_ptr = index_granularity_ptr->optimize())
            index_granularity_ptr = std::move(new_granularity_ptr);
    }
}

void MergeTreeDataPartCompact::loadIndexGranularity()
{
    if (getColumns().empty())
        throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No columns in part {}", name);

    const size_t marks_per_granule
        = index_granularity_info.mark_type.with_substreams ? getColumnsSubstreams().getTotalSubstreams() : getColumns().size();

    const auto column_of_mark = getColumnOfEachMark();
    const auto data_checksum = checksums.files.find(DATA_FILE_NAME_WITH_EXTENSION);
    std::optional<CompactPartColumnSizesFromMarks> column_sizes;
    if (column_of_mark.size() == marks_per_granule && data_checksum != checksums.files.end())
        column_sizes.emplace(getColumns().size());

    loadIndexGranularityImpl(
        index_granularity,
        index_granularity_info,
        marks_per_granule,
        getDataPartStorage(),
        *storage.getSettings(),
        &column_of_mark,
        column_sizes ? &*column_sizes : nullptr);

    if (column_sizes)
        column_compressed_sizes = column_sizes->finish(data_checksum->second.file_size);
}

void MergeTreeDataPartCompact::loadMarksToCache(const Names & column_names, MarkCache * mark_cache) const
{
    if (column_names.empty() || !mark_cache)
        return;

    auto context = storage.getContext();
    auto info_for_read = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), std::make_shared<AlterConversions>());

    LOG_TEST(getLogger("MergeTreeDataPartCompact"), "Loading marks into mark cache for columns {} of part {}", toString(column_names), name);

    MergeTreeMarksLoader loader(
        info_for_read,
        mark_cache,
        index_granularity_info.getMarksFilePath(DATA_FILE_NAME),
        index_granularity->getMarksCount(),
        index_granularity_info,
        /*save_marks_in_cache=*/ true,
        context->getReadSettings(),
        /*load_marks_threadpool_=*/ nullptr,
        index_granularity_info.mark_type.with_substreams ? getColumnsSubstreams().getTotalSubstreams() : getColumns().size(),
        context->getSettingsRef()[Setting::use_streaming_marks_compression],
        /*decode_all_marks=*/ true);

    loader.loadMarks();
}

void MergeTreeDataPartCompact::removeMarksFromCache(MarkCache * mark_cache) const
{
    if (!mark_cache)
        return;

    auto mark_path = index_granularity_info.getMarksFilePath(DATA_FILE_NAME);
    auto key = MarkCache::hash(getDataPartStorage().getDiskName() + ":" + (fs::path(getRelativePathOfActivePart()) / mark_path).string());
    mark_cache->remove(key);
}

bool MergeTreeDataPartCompact::hasColumnFiles(const NameAndTypePair & column) const
{
    if (!getColumnPosition(column.getNameInStorage()))
        return false;

    auto bin_checksum = checksums.files.find(DATA_FILE_NAME_WITH_EXTENSION);
    auto mrk_checksum = checksums.files.find(DATA_FILE_NAME + getMarksFileExtension());

    return (bin_checksum != checksums.files.end() && mrk_checksum != checksums.files.end());
}

std::optional<time_t> MergeTreeDataPartCompact::getColumnModificationTime(const String & /* column_name */) const
{
    return getDataPartStorage().getFileLastModified(DATA_FILE_NAME_WITH_EXTENSION).epochTime();
}

void MergeTreeDataPartCompact::doCheckConsistency(bool require_part_metadata) const
{
    String mrk_file_name = DATA_FILE_NAME + getMarksFileExtension();

    if (!checksums.empty())
    {
        /// count.txt should be present even in non custom-partitioned parts
        if (!checksums.files.contains("count.txt"))
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No checksum for count.txt");

        if (require_part_metadata)
        {
            if (!checksums.files.contains(mrk_file_name))
                throw Exception(
                    ErrorCodes::NO_FILE_IN_DATA_PART,
                    "No marks file checksum for column in part {}",
                    getDataPartStorage().getFullPath());
            if (!checksums.files.contains(DATA_FILE_NAME_WITH_EXTENSION))
                throw Exception(
                    ErrorCodes::NO_FILE_IN_DATA_PART,
                    "No data file checksum for in part {}",
                    getDataPartStorage().getFullPath());
        }
    }

    /// Checksums regenerated from the files on disk by `loadChecksums` describe those files as they are,
    /// so they cannot vouch for a marks file torn by a crash: check the shape of the marks files directly
    /// in that case too, as when there are no checksums at all.
    if (!hasTrustworthyChecksums())
    {
        {
            /// count.txt should be present even in non custom-partitioned parts
            std::string file_path = "count.txt";
            if (!getDataPartStorage().existsFile(file_path) || getDataPartStorage().getFileSize(file_path) == 0)
                throw Exception(
                    ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                    "Part {} is broken: {} is empty",
                    getDataPartStorage().getRelativePath(),
                    pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / file_path));
        }

        /// The marks alone do not prove that the data is there: checksums regenerated from the files on disk
        /// would not notice that `data.bin` is gone entirely, and missing checksums cannot tell it at all.
        if (getDataPartStorage().existsFile(mrk_file_name) && !getDataPartStorage().existsFile(DATA_FILE_NAME_WITH_EXTENSION))
            throw Exception(
                ErrorCodes::NO_FILE_IN_DATA_PART,
                "Part {} is broken: no data file {} for marks file {}",
                getDataPartStorage().getRelativePath(),
                DATA_FILE_NAME_WITH_EXTENSION,
                mrk_file_name);

        /// Check that marks are nonempty and have the consistent size with columns number.

        if (getDataPartStorage().existsFile(mrk_file_name))
        {
            UInt64 file_size = getDataPartStorage().getFileSize(mrk_file_name);
            if (!file_size)
                throw Exception(
                    ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                    "Part {} is broken: {} is empty.",
                    getDataPartStorage().getRelativePath(),
                    pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / mrk_file_name));

            /// The size of compressed marks does not follow from the number of marks, so check their
            /// decompressed size instead. With marks for substreams, each granule has a mark per substream.
            UInt64 marks_payload_size = index_granularity_info.mark_type.compressed ? readFile(mrk_file_name)->ignoreAll() : file_size;
            size_t num_marks_in_granule = index_granularity_info.mark_type.with_substreams
                ? getColumnsSubstreams().getTotalSubstreams() : getColumns().size();
            UInt64 expected_payload_size = index_granularity_info.getMarkSizeInBytes(num_marks_in_granule) * index_granularity->getMarksCount();
            if (expected_payload_size != marks_payload_size)
                throw Exception(
                    ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                    "Part {} is broken: bad size of marks in file '{}': {}, must be: {}",
                    getDataPartStorage().getRelativePath(),
                    pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / mrk_file_name),
                    marks_payload_size, expected_payload_size);

            checkDataFileCoversMarks(DATA_FILE_NAME_WITH_EXTENSION, mrk_file_name, num_marks_in_granule);
        }
    }
}

bool MergeTreeDataPartCompact::isStoredOnRemoteDisk() const
{
    return getDataPartStorage().isStoredOnRemoteDisk();
}

bool MergeTreeDataPartCompact::isStoredOnReadonlyDisk() const
{
    return getDataPartStorage().isReadonly();
}

bool MergeTreeDataPartCompact::isStoredOnRemoteDiskWithZeroCopySupport() const
{
    return getDataPartStorage().supportZeroCopyReplication();
}

MergeTreeDataPartCompact::~MergeTreeDataPartCompact()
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

}
