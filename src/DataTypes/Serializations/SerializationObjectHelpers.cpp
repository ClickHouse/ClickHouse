#include <DataTypes/Serializations/SerializationObjectHelpers.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnVariant.h>
#include <Common/SipHash.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

std::vector<std::pair<std::string_view, ColumnPtr>> flattenSharedDataPathsForBucket(
    const IColumn & shared_data_column, size_t start, size_t end,
    const DataTypePtr & path_type, size_t target_bucket, size_t num_buckets)
{
    /// First, iterate over shared data and collect values of
    /// all paths that are stored there into separate columns.
    /// Each column is densified to have a value for every row (a default where the path is absent).
    /// Gaps in a path column are backfilled with a single bulk insertManyDefaults right before storing
    /// a real value (and once at the end), which removes the per-row scan over every accumulated path
    /// column. The number of defaults materialized is unchanged; only the scan is removed.
    /// Use string_view keys referencing data in shared_data_paths column to avoid copying path strings.
    /// With `DEFAULT PATH TYPE T` shared data stores values of type `T`, not binary `Dynamic` values.
    const bool is_dynamic_path_type = isDynamic(path_type);
    std::unordered_map<std::string_view, MutableColumnPtr> flattened_shared_data_paths;
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);
    auto flatten_loop = [&](auto && insert_value)
    {
        for (size_t i = start; i != end; ++i)
        {
            size_t offset_start = shared_data_offsets[ssize_t(i) - 1];
            size_t offset_end = shared_data_offsets[ssize_t(i)];
            size_t row = i - start;
            for (size_t j = offset_start; j != offset_end; ++j)
            {
                std::string_view path = shared_data_paths->getDataAt(j);
                /// Skip paths not belonging to target bucket.
                if (getSharedDataPathBucket(path, num_buckets) != target_bucket)
                    continue;

                auto it = flattened_shared_data_paths.find(path);
                /// If we see this path for the first time, add it to the list and create a column for it.
                if (it == flattened_shared_data_paths.end())
                    it = flattened_shared_data_paths.emplace(path, path_type->createColumn()).first;

                /// Backfill defaults for the rows where this path was absent, up to the current row.
                if (it->second->size() < row)
                    it->second->insertManyDefaults(row - it->second->size());

                insert_value(*it->second, j);
            }
        }
    };

    if (is_dynamic_path_type)
    {
        const auto * values_str = assert_cast<const ColumnString *>(shared_data_values);
        flatten_loop([&](IColumn & dst, size_t j) { ColumnObject::deserializeValueFromSharedData(values_str, j, dst); });
    }
    else
    {
        flatten_loop([&](IColumn & dst, size_t j) { ColumnObject::insertDefaultTypeDynamicPathValueFrom(assert_cast<ColumnVariant &>(dst), *shared_data_values, j); });
    }

    /// Backfill defaults for the trailing rows where each path was absent.
    size_t num_rows = end - start;
    for (const auto & [_, column] : flattened_shared_data_paths)
    {
        if (column->size() < num_rows)
            column->insertManyDefaults(num_rows - column->size());
    }

    /// Collect into a sorted vector.
    std::vector<std::pair<std::string_view, ColumnPtr>> result;
    result.reserve(flattened_shared_data_paths.size());
    for (auto & [path, column] : flattened_shared_data_paths)
        result.emplace_back(path, column->getPtr());

    std::sort(result.begin(), result.end());
    return result;
}

std::vector<std::string_view> scanPathNamesForBucket(
    const IColumn & shared_data_column, size_t start, size_t end,
    size_t target_bucket, size_t num_buckets)
{
    /// Collect unique path names belonging to target_bucket without materializing ColumnDynamic columns.
    /// Use string_view referencing data in shared_data_paths column to avoid copying path strings.
    std::unordered_set<std::string_view> path_names;
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);
    for (size_t i = start; i != end; ++i)
    {
        size_t offset_start = shared_data_offsets[ssize_t(i) - 1];
        size_t offset_end = shared_data_offsets[ssize_t(i)];
        for (size_t j = offset_start; j != offset_end; ++j)
        {
            std::string_view path = shared_data_paths->getDataAt(j);
            if (getSharedDataPathBucket(path, num_buckets) != target_bucket)
                continue;
            path_names.insert(path);
        }
    }

    std::vector<std::string_view> result(path_names.begin(), path_names.end());
    std::sort(result.begin(), result.end());
    return result;
}

std::vector<std::pair<std::string_view, ColumnPtr>> flattenPaths(const ColumnObject & object_column)
{
    const auto & default_path_type = object_column.getDefaultPathType();
    auto path_type = default_path_type ? DataTypeObject::getTypeOfRuntimePaths(default_path_type) : object_column.getDynamicType();
    auto all_paths = flattenSharedDataPathsForBucket(*object_column.getSharedDataPtr(), 0, object_column.size(), path_type, 0, 1);
    for (const auto & [path, column] : object_column.getDynamicPaths())
        all_paths.emplace_back(path, column);
    std::sort(all_paths.begin(), all_paths.end());
    return all_paths;
}

template <typename PathsContainer>
void unflattenAndInsertPaths(const PathsContainer & flattened_paths, MutableColumns && flattened_columns, ColumnObject & object_column, size_t num_rows)
{
    /// Iterate over paths and try to add them to dynamic paths until the limit is reached.
    /// All remaining paths will be inserted into shared data.
    std::map<std::string_view, ColumnPtr> paths_for_shared_data;
    for (size_t i = 0; i != flattened_paths.size(); ++i)
    {
        if (object_column.canAddNewDynamicPath())
            object_column.addNewDynamicPath(flattened_paths[i], std::move(flattened_columns[i]));
        else
            paths_for_shared_data.emplace(flattened_paths[i], std::move(flattened_columns[i]));
    }

    auto [shared_data_paths, shared_data_values] = object_column.getSharedDataPathsAndValues<IColumn>();
    auto & shared_data_offsets = object_column.getSharedDataOffsets();
    if (object_column.hasDefaultPathType())
    {
        for (size_t i = 0; i != num_rows; ++i)
        {
            for (const auto & [path, column] : paths_for_shared_data)
                ColumnObject::serializePathAndValueIntoSharedData(shared_data_paths, shared_data_values, path, assert_cast<const ColumnVariant &>(*column), i);
            shared_data_offsets.push_back(shared_data_paths->size());
        }
    }
    else
    {
        auto * shared_data_values_str = assert_cast<ColumnString *>(shared_data_values);
        for (size_t i = 0; i != num_rows; ++i)
        {
            for (const auto & [path, column] : paths_for_shared_data)
                ColumnObject::serializePathAndValueIntoSharedData(shared_data_paths, shared_data_values_str, path, assert_cast<const ColumnDynamic &>(*column), i);
            shared_data_offsets.push_back(shared_data_paths->size());
        }
    }
}

template void unflattenAndInsertPaths<std::vector<String>>(
    const std::vector<String> &, MutableColumns &&, ColumnObject &, size_t);

template void unflattenAndInsertPaths<VectorWithMemoryTracking<String>>(
    const VectorWithMemoryTracking<String> &, MutableColumns &&, ColumnObject &, size_t);

size_t getSharedDataPathBucket(std::string_view path, size_t num_buckets)
{
    /// Do not change the hash function here, it will break paths
    /// reading from buckets as we read only corresponding bucket.
    SipHash hash;
    hash.update(path);
    return hash.get64() % num_buckets;
}

SharedDataBucketsSplitter::SharedDataBucketsSplitter(const IColumn & shared_data_column_, size_t start_, size_t end_, size_t num_buckets_)
    : shared_data_column(shared_data_column_)
    , start(start_)
    , end(end_)
    , num_buckets(num_buckets_)
    , bucket_num_paths(num_buckets_, 0)
    , bucket_paths_chars_size(num_buckets_, 0)
    , bucket_values_chars_size(num_buckets_, 0)
{
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);
    const auto & paths_offsets = shared_data_paths->getOffsets();
    /// With `DEFAULT PATH TYPE T` the values column has type `T`, which is not necessarily `String`.
    const auto * values_string = typeid_cast<const ColumnString *>(shared_data_values);
    const std::optional<ColumnString::OffsetsView> values_offsets = values_string ? std::optional<ColumnString::OffsetsView>(values_string->getOffsets()) : std::nullopt;

    /// Compute the bucket for every path once and accumulate per-bucket sizes, so `extractBucket` can
    /// pre-allocate each bucket exactly and does not recompute the path hashes.
    path_buckets.reserve(shared_data_offsets[ssize_t(end) - 1] - shared_data_offsets[ssize_t(start) - 1]);
    for (size_t i = start; i != end; ++i)
    {
        size_t offset_start = shared_data_offsets[ssize_t(i) - 1];
        size_t offset_end = shared_data_offsets[ssize_t(i)];
        for (size_t j = offset_start; j != offset_end; ++j)
        {
            size_t bucket = getSharedDataPathBucket(shared_data_paths->getDataAt(j), num_buckets);
            path_buckets.push_back(static_cast<UInt8>(bucket));
            ++bucket_num_paths[bucket];
            /// The number of chars occupied by value `j` (exactly what `insertFrom` appends) is the
            /// difference of consecutive string offsets.
            bucket_paths_chars_size[bucket] += paths_offsets[ssize_t(j)] - paths_offsets[ssize_t(j) - 1];
            if (values_offsets)
                bucket_values_chars_size[bucket] += (*values_offsets)[ssize_t(j)] - (*values_offsets)[ssize_t(j) - 1];
        }
    }
}

ColumnPtr SharedDataBucketsSplitter::extractBucket(size_t bucket) const
{
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);

    auto bucket_column = shared_data_column.cloneEmpty();
    auto [bucket_paths, bucket_values, bucket_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(*bucket_column);

    /// Pre-allocate exactly to avoid power-of-two over-allocation.
    bucket_paths->getChars().reserve_exact(bucket_paths_chars_size[bucket]);
    bucket_paths->getOffsets().reserve_exact(bucket_num_paths[bucket]);
    auto * bucket_values_string = typeid_cast<ColumnString *>(bucket_values);
    if (bucket_values_string)
    {
        bucket_values_string->getChars().reserve_exact(bucket_values_chars_size[bucket]);
        bucket_values_string->getOffsets().reserve_exact(bucket_num_paths[bucket]);
    }
    else
    {
        bucket_values->reserve(bucket_num_paths[bucket]);
    }
    bucket_offsets->reserve_exact(end - start);

    auto extract_loop = [&](auto * dst_values, const auto * src_values)
    {
        size_t path_index = 0;
        for (size_t i = start; i != end; ++i)
        {
            size_t offset_start = shared_data_offsets[ssize_t(i) - 1];
            size_t offset_end = shared_data_offsets[ssize_t(i)];
            for (size_t j = offset_start; j != offset_end; ++j, ++path_index)
            {
                if (path_buckets[path_index] == bucket)
                {
                    bucket_paths->insertFrom(*shared_data_paths, j);
                    dst_values->insertFrom(*src_values, j);
                }
            }

            bucket_offsets->push_back(bucket_paths->size());
        }
    };

    if (bucket_values_string)
        extract_loop(bucket_values_string, assert_cast<const ColumnString *>(shared_data_values));
    else
        extract_loop(bucket_values, shared_data_values);

    return bucket_column;
}

std::vector<std::pair<std::string_view, ColumnPtr>> SharedDataBucketsSplitter::flattenBucket(size_t bucket, const DataTypePtr & dynamic_type) const
{
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);

    /// Collect values of the paths belonging to this bucket into separate columns. Each column is
    /// densified to have a value for every row (a default where the path is absent). Gaps are backfilled
    /// with a single bulk insertManyDefaults right before storing a real value (and once at the end),
    /// which removes the per-row scan over every accumulated path column. The number of defaults
    /// materialized is unchanged; only the scan is removed.
    /// Keys are string_views referencing shared_data_paths to avoid copying path strings.
    const bool is_dynamic_path_type = isDynamic(dynamic_type);
    std::unordered_map<std::string_view, MutableColumnPtr> flattened_shared_data_paths;
    auto flatten_loop = [&](auto && insert_value)
    {
        size_t path_index = 0;
        for (size_t i = start; i != end; ++i)
        {
            size_t offset_start = shared_data_offsets[ssize_t(i) - 1];
            size_t offset_end = shared_data_offsets[ssize_t(i)];
            size_t row = i - start;
            for (size_t j = offset_start; j != offset_end; ++j, ++path_index)
            {
                /// Skip paths not belonging to this bucket (bucket assignment precomputed in the constructor).
                if (path_buckets[path_index] != bucket)
                    continue;

                std::string_view path = shared_data_paths->getDataAt(j);
                auto it = flattened_shared_data_paths.find(path);
                /// If we see this path for the first time, add it to the list and create a column for it.
                if (it == flattened_shared_data_paths.end())
                    it = flattened_shared_data_paths.emplace(path, dynamic_type->createColumn()).first;

                /// Backfill defaults for the rows where this path was absent, up to the current row.
                if (it->second->size() < row)
                    it->second->insertManyDefaults(row - it->second->size());

                insert_value(*it->second, j);
            }
        }
    };

    if (is_dynamic_path_type)
    {
        const auto * values_str = assert_cast<const ColumnString *>(shared_data_values);
        flatten_loop([&](IColumn & dst, size_t j) { ColumnObject::deserializeValueFromSharedData(values_str, j, dst); });
    }
    else
    {
        flatten_loop([&](IColumn & dst, size_t j) { ColumnObject::insertDefaultTypeDynamicPathValueFrom(assert_cast<ColumnVariant &>(dst), *shared_data_values, j); });
    }

    /// Backfill defaults for the trailing rows where each path was absent.
    size_t num_rows = end - start;
    for (const auto & [_, column] : flattened_shared_data_paths)
    {
        if (column->size() < num_rows)
            column->insertManyDefaults(num_rows - column->size());
    }

    /// Keep paths sorted for consistency.
    std::vector<std::pair<std::string_view, ColumnPtr>> result;
    result.reserve(flattened_shared_data_paths.size());
    for (const auto & [path, column] : flattened_shared_data_paths)
        result.emplace_back(path, column->getPtr());
    std::sort(result.begin(), result.end());
    return result;
}

void collectSharedDataFromBuckets(const Columns & shared_data_buckets, IColumn & shared_data_column, const String * paths_prefix)
{
    const auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(shared_data_column);
    auto * shared_data_values_string = typeid_cast<ColumnString *>(shared_data_values);
    std::vector<const ColumnString *> shared_data_paths_buckets(shared_data_buckets.size());
    std::vector<const IColumn *> shared_data_values_buckets(shared_data_buckets.size());
    std::vector<std::optional<ColumnArray::OffsetsView>> shared_data_offsets_buckets(shared_data_buckets.size());
    for (size_t i = 0; i != shared_data_buckets.size(); ++i)
        std::tie(shared_data_paths_buckets[i], shared_data_values_buckets[i], shared_data_offsets_buckets[i]) = ColumnObject::getSharedDataPathsValuesAndOffsets<IColumn>(*shared_data_buckets[i]);

    size_t num_rows = shared_data_buckets[0]->size();
    /// Every row is collected from all buckets at once, so a shorter bucket would be indexed out of bounds.
    for (size_t bucket = 1; bucket != shared_data_buckets.size(); ++bucket)
    {
        if (shared_data_buckets[bucket]->size() != num_rows)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Bucket {} of Object shared data has {} rows, but bucket 0 has {} rows",
                bucket,
                shared_data_buckets[bucket]->size(),
                num_rows);
    }

    auto collect_loop = [&](auto * dst_values)
    {
        std::vector<std::tuple<std::string_view, size_t, size_t>> all_paths;
        for (size_t i = 0; i != num_rows; ++i)
        {
            /// Shared data contains paths in sorted order in each row.
            /// Collect all paths from all buckets in this row and sort them.
            /// Save each path bucket and index to be able find corresponding value later.
            all_paths.clear();
            for (size_t bucket = 0; bucket != shared_data_buckets.size(); ++bucket)
            {
                size_t offset_start = (*shared_data_offsets_buckets[bucket])[ssize_t(i) - 1];
                size_t offset_end = (*shared_data_offsets_buckets[bucket])[ssize_t(i)];

                /// If no paths prefix specified, collect all paths.
                if (!paths_prefix)
                {
                    for (size_t j = offset_start; j != offset_end; ++j)
                    {
                        auto path = shared_data_paths_buckets[bucket]->getDataAt(j);
                        all_paths.emplace_back(path, bucket, j);
                    }
                }
                /// Otherwise collect only paths that match the prefix.
                else
                {
                    size_t lower_bound_index = ColumnObject::findPathLowerBoundInSharedData(*paths_prefix, *shared_data_paths_buckets[bucket], offset_start, offset_end);
                    for (; lower_bound_index != offset_end; ++lower_bound_index)
                    {
                        auto path = shared_data_paths_buckets[bucket]->getDataAt(lower_bound_index);
                        if (!path.starts_with(*paths_prefix))
                            break;
                        auto sub_path = path.substr(paths_prefix->size());
                        all_paths.emplace_back(sub_path, bucket, lower_bound_index);
                    }
                }
            }

            std::sort(all_paths.begin(), all_paths.end());
            for (const auto [path, bucket, offset] : all_paths)
            {
                shared_data_paths->insertData(path.data(), path.size());
                dst_values->insertFrom(*shared_data_values_buckets[bucket], offset);
            }

            shared_data_offsets->push_back(shared_data_paths->size());
        }
    };

    if (shared_data_values_string)
        collect_loop(shared_data_values_string);
    else
        collect_loop(shared_data_values);
}

namespace
{

template <typename T>
ColumnPtr createPathsIndexesImpl(const std::unordered_map<std::string_view, size_t> & path_to_index, const ColumnString & paths_column, size_t start, size_t end)
{
    auto indexes_column = ColumnVector<T>::create();
    auto & data = indexes_column->getData();
    data.reserve(end - start);
    for (size_t i = start; i < end; ++i)
        data.push_back(static_cast<T>(path_to_index.at(paths_column.getDataAt(i))));
    return indexes_column;
}

template <typename T = UInt8>
void deserializeIndexesAndCollectPathsImpl(ColumnString & paths_column, ReadBuffer & istr, VectorWithMemoryTracking<String> && paths, size_t limit)
{
    auto & data = paths_column.getChars();
    auto & offsets = paths_column.getOffsets();
    size_t offset = data.size();

    /// Avoiding calling resize in a loop improves the performance.
    data.resize(std::max(data.capacity(), static_cast<size_t>(4096)));

    /// The number of indexes comes from the offsets, so stopping at the end of the stream would leave the
    /// paths column shorter than the offsets say and it would be read out of bounds.
    for (size_t i = 0; i != limit; ++i)
    {
        T index;
        readBinaryLittleEndian(index, istr);

        if (index >= paths.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object path index is out of range: {} >= {}", static_cast<UInt64>(index), paths.size());

        const String & path = paths[index];
        offset += path.size();
        offsets.push_back(offset);

        /// Reallocate data if needed.
        if (unlikely(offset > data.size()))
            data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset, data.size() * 2)));

        memcpy(&data[offset - path.size()], path.data(), path.size());
    }

    data.resize_exact(offset);
}

}

std::pair<ColumnPtr, DataTypePtr> createPathsIndexes(const std::unordered_map<std::string_view, size_t> & path_to_index, const IColumn & paths_column, size_t start, size_t end)
{
    const auto & paths_string_column = assert_cast<const ColumnString &>(paths_column);
    auto indexes_type = getSmallestIndexesType(path_to_index.size());
    switch (indexes_type->getTypeId())
    {
        case TypeIndex::UInt8:
            return {createPathsIndexesImpl<UInt8>(path_to_index, paths_string_column, start, end), indexes_type};
        case TypeIndex::UInt16:
            return {createPathsIndexesImpl<UInt16>(path_to_index, paths_string_column, start, end), indexes_type};
        case TypeIndex::UInt32:
            return {createPathsIndexesImpl<UInt32>(path_to_index, paths_string_column, start, end), indexes_type};
        case TypeIndex::UInt64:
            return {createPathsIndexesImpl<UInt64>(path_to_index, paths_string_column, start, end), indexes_type};
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of paths indexes: {}", indexes_type->getName());
    }
}

void deserializeIndexesAndCollectPaths(IColumn & paths_column, ReadBuffer & istr, VectorWithMemoryTracking<String> && paths, size_t limit)
{
    auto & paths_string_column = assert_cast<ColumnString &>(paths_column);
    auto indexes_type = getSmallestIndexesType(paths.size());
    switch (indexes_type->getTypeId())
    {
        case TypeIndex::UInt8:
            deserializeIndexesAndCollectPathsImpl<UInt8>(paths_string_column, istr, std::move(paths), limit);
            break;
        case TypeIndex::UInt16:
            deserializeIndexesAndCollectPathsImpl<UInt16>(paths_string_column, istr, std::move(paths), limit);
            break;
        case TypeIndex::UInt32:
            deserializeIndexesAndCollectPathsImpl<UInt32>(paths_string_column, istr, std::move(paths), limit);
            break;
        case TypeIndex::UInt64:
            deserializeIndexesAndCollectPathsImpl<UInt64>(paths_string_column, istr, std::move(paths), limit);
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column type of paths indexes: {}", indexes_type->getName());
    }
}

void writeMarkDelta(const MarkInCompressedFile & mark, size_t previous_compressed_offset, WriteBuffer & buf)
{
    if (mark.offset_in_compressed_file < previous_compressed_offset)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Compressed offset of a mark {} is less than the previous one {}",
            mark.offset_in_compressed_file,
            previous_compressed_offset);

    writeVarUInt(mark.offset_in_compressed_file - previous_compressed_offset, buf);
    writeVarUInt(mark.offset_in_decompressed_block, buf);
}

MarkInCompressedFile readMarkDelta(size_t previous_compressed_offset, ReadBuffer & buf)
{
    MarkInCompressedFile mark{};
    size_t delta = 0;
    readVarUInt(delta, buf);
    mark.offset_in_compressed_file = previous_compressed_offset + delta;
    readVarUInt(mark.offset_in_decompressed_block, buf);
    return mark;
}


ISerialization::SerializeBinaryBulkSettings getObjectPathDataSerializationSettings(
    const ISerialization::SerializeBinaryBulkSettings & settings, MergeTreeObjectSharedDataSerializationVersion nested_shared_data_version)
{
    ISerialization::SerializeBinaryBulkSettings path_settings;
    path_settings.data_part_type = MergeTreeDataPartType::Compact;
    path_settings.position_independent_encoding = true;
    path_settings.low_cardinality_max_dictionary_size = 0;
    path_settings.use_specialized_prefixes_and_suffixes_substreams = true;
    path_settings.use_compact_variant_discriminators_serialization = true;
    path_settings.dynamic_serialization_version = MergeTreeDynamicSerializationVersion::V3;
    path_settings.object_serialization_version = MergeTreeObjectSerializationVersion::V3;
    path_settings.object_shared_data_serialization_version = nested_shared_data_version;
    path_settings.object_shared_data_target_chunk_rows = settings.object_shared_data_target_chunk_rows;
    path_settings.object_typed_shared_data_serialization_version = settings.object_typed_shared_data_serialization_version;
    path_settings.max_shared_typed_paths_to_store_separately_in_compact_parts
        = settings.max_shared_typed_paths_to_store_separately_in_compact_parts;
    path_settings.write_statistics = ISerialization::SerializeBinaryBulkSettings::StatisticsMode::NONE;
    path_settings.min_compress_block_size = settings.min_compress_block_size;
    return path_settings;
}

}
