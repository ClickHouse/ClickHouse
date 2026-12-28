#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/DataTypesCache.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ObjectSharedDataPathsStatistics.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVariant.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <base/sanitizer_defs.h>
#include <base/unaligned.h>

#include <atomic>

namespace DB
{

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CORRUPTED_DATA;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int PARAMETER_OUT_OF_BOUND;
}

namespace
{

template <typename Container, typename Compare>
void sortAndKeepTop(Container & container, size_t limit, Compare compare)
{
    if (container.size() <= limit)
    {
        std::sort(container.begin(), container.end(), compare);
        return;
    }

    if (limit == 0)
    {
        container.clear();
        return;
    }

    auto nth = container.begin() + limit;
    std::nth_element(container.begin(), nth, container.end(), compare);
    container.resize(limit);
    std::sort(container.begin(), container.end(), compare);
}

UInt64 generateDynamicStructureId()
{
    static std::atomic<UInt64> next_id = 1;
    return next_id.fetch_add(1, std::memory_order_relaxed);
}

/// A merge has one source structure per merged part, so the cache rarely reaches this size.
constexpr size_t MAX_INSERT_FROM_MAPPINGS = 256;

/// Elements of `columns` at `positions`.
template <typename Columns>
struct ColumnsAtPositions
{
    const Columns & columns;
    const VectorWithMemoryTracking<size_t> & positions;

    [[nodiscard]] size_t size() const { return positions.size(); }
    [[nodiscard]] bool empty() const { return positions.empty(); }
    const auto & operator[](size_t i) const { return columns[positions[i]]; }
};

const SerializationPtr & getDynamicSerialization()
{
    static thread_local const SerializationPtr dynamic_serialization = DataTypeDynamic().getDefaultSerialization();
    return dynamic_serialization;
}

bool defaultPathTypesEqual(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return lhs ? rhs && lhs->equals(*rhs) : !rhs;
}

struct ColumnObjectCheckpoint : public ColumnCheckpoint
{
    using CheckpointsMap = UnorderedMapWithMemoryTracking<std::string_view, ColumnCheckpointPtr>;

    ColumnObjectCheckpoint(size_t size_, CheckpointsMap typed_paths_, CheckpointsMap dynamic_paths_, ColumnCheckpointPtr shared_data_)
        : ColumnCheckpoint(size_)
        , typed_paths(std::move(typed_paths_))
        , dynamic_paths(std::move(dynamic_paths_))
        , shared_data(std::move(shared_data_))
    {
    }

    CheckpointsMap typed_paths;
    CheckpointsMap dynamic_paths;
    ColumnCheckpointPtr shared_data;
};

}

ColumnObject::ColumnObject(
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_,
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> dynamic_paths_,
    MutableColumnPtr shared_data_,
    size_t max_dynamic_paths_,
    size_t max_dynamic_paths_upper_bound_,
    size_t global_max_dynamic_paths_,
    size_t max_dynamic_types_,
    const StatisticsPtr & statistics_,
    const DataTypePtr & default_path_type_,
    UInt64 dynamic_structure_id_)
    : shared_data(std::move(shared_data_))
    , default_path_type(default_path_type_)
    , default_path_values_type(default_path_type ? removeNullableOrLowCardinalityNullable(default_path_type) : nullptr)
    , default_path_values_serialization(default_path_values_type ? default_path_values_type->getDefaultSerialization() : nullptr)
    , max_dynamic_paths(max_dynamic_paths_)
    , max_dynamic_paths_upper_bound(max_dynamic_paths_upper_bound_)
    , global_max_dynamic_paths(global_max_dynamic_paths_)
    , max_dynamic_types(max_dynamic_types_)
    , statistics(statistics_)
{
    checkSharedDataColumn();

    typed_paths.reserve(typed_paths_.size());
    sorted_typed_paths.reserve(typed_paths_.size());
    for (auto & [path, column] : typed_paths_)
    {
        auto it = typed_paths.emplace(path, std::move(column)).first;
        sorted_typed_paths.push_back(it->first);
    }
    std::sort(sorted_typed_paths.begin(), sorted_typed_paths.end());

    sorted_typed_path_columns.reserve(sorted_typed_paths.size());
    for (const auto & path : sorted_typed_paths)
        sorted_typed_path_columns.push_back(typed_paths.find(path)->second.get());

    dynamic_paths.reserve(dynamic_paths_.size());
    if (default_path_type)
        default_type_dynamic_paths_ptrs.reserve(dynamic_paths_.size());
    else
        dynamic_paths_ptrs.reserve(dynamic_paths_.size());
    for (auto & [path, column] : dynamic_paths_)
    {
        /// Capture the raw pointer from the `MutableColumnPtr` before moving it. Going through
        /// `it->second.get()` after the move would call `WrappedPtr::get` (non-const), which
        /// asserts `use_count() == 1`; that breaks when this constructor is reached via
        /// `create(const ColumnPtr &, ...)` while the caller still holds shared references.
        checkDynamicPathColumn(path, *column);
        auto * raw_ptr = column.get();
        auto it = dynamic_paths.emplace(path, std::move(column)).first;
        if (default_path_type)
            default_type_dynamic_paths_ptrs[path] = assert_cast<ColumnVariant *>(raw_ptr);
        else
            dynamic_paths_ptrs[path] = assert_cast<ColumnDynamic *>(raw_ptr);
        sorted_dynamic_paths.insert(it->first);
    }

    if (dynamic_structure_id_)
    {
        if (max_dynamic_paths != dynamic_paths.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Object column with fixed dynamic structure must have max_dynamic_paths equal to the number of dynamic paths: {} != {}",
                max_dynamic_paths,
                dynamic_paths.size());

        dynamic_structure_id = dynamic_structure_id_;
        rebuildSortedDynamicPathColumns();
    }
}

ColumnObject::ColumnObject(
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_, size_t max_dynamic_paths_, size_t max_dynamic_types_, const DataTypePtr & default_path_type_)
    : default_path_type(default_path_type_)
    , default_path_values_type(default_path_type ? removeNullableOrLowCardinalityNullable(default_path_type) : nullptr)
    , default_path_values_serialization(default_path_values_type ? default_path_values_type->getDefaultSerialization() : nullptr)
    , max_dynamic_paths(max_dynamic_paths_)
    , max_dynamic_paths_upper_bound(max_dynamic_paths_)
    , global_max_dynamic_paths(max_dynamic_paths_)
    , max_dynamic_types(max_dynamic_types_)
{
    typed_paths.reserve(typed_paths_.size());
    sorted_typed_paths.reserve(typed_paths_.size());
    for (auto & [path, column] : typed_paths_)
    {
        if (!column->empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected non-empty typed path column in ColumnObject constructor");
        auto it = typed_paths.emplace(path, std::move(column)).first;
        sorted_typed_paths.push_back(it->first);
    }

    std::sort(sorted_typed_paths.begin(), sorted_typed_paths.end());

    sorted_typed_path_columns.reserve(sorted_typed_paths.size());
    for (const auto & path : sorted_typed_paths)
        sorted_typed_path_columns.push_back(typed_paths.find(path)->second.get());

    shared_data = createSharedDataColumn();
}

MutableColumnPtr ColumnObject::createSharedDataColumn() const
{
    MutableColumns paths_and_values;
    paths_and_values.emplace_back(ColumnString::create());
    if (default_path_values_type)
        paths_and_values.emplace_back(default_path_values_type->createColumn());
    else
        paths_and_values.emplace_back(ColumnString::create());
    return ColumnArray::create(ColumnTuple::create(std::move(paths_and_values)));
}

void ColumnObject::checkSharedDataColumn() const
{
    /// Validate `Array(Tuple(String, values))` without allocating a temporary column on the hot path.
    const auto * array_col = typeid_cast<const ColumnArray *>(shared_data.get());
    const auto * tuple_col = array_col ? typeid_cast<const ColumnTuple *>(&array_col->getData()) : nullptr;
    bool ok = tuple_col && tuple_col->tupleSize() == 2 && typeid_cast<const ColumnString *>(&tuple_col->getColumn(0)) != nullptr;
    if (ok && !default_path_type)
        ok = typeid_cast<const ColumnString *>(&tuple_col->getColumn(1)) != nullptr;
#if defined(DEBUG_OR_SANITIZER_BUILD)
    if (ok && default_path_type)
        ok = tuple_col->getColumn(1).getName() == default_path_values_type->createColumn()->getName();
#endif
    if (!ok)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected shared data column {} in ColumnObject constructor", shared_data->getName());
}

MutableColumnPtr ColumnObject::createDynamicPathColumn() const
{
    if (!default_path_type)
        return ColumnDynamic::create(max_dynamic_types);

    MutableColumns variants;
    variants.push_back(default_path_values_type->createColumn());
    return ColumnVariant::create(std::move(variants));
}

void ColumnObject::checkDynamicPathColumn(std::string_view path, const IColumn & column) const
{
    /// Names are compared: `structureEquals` of `LowCardinality` depends on the width of its indexes,
    /// and `ColumnDynamic::structureEquals` also compares the limit on types, which may legitimately differ.
    bool matches = false;
    if (!default_path_type)
    {
        matches = typeid_cast<const ColumnDynamic *>(&column) != nullptr;
    }
    else
    {
        const auto * variant = typeid_cast<const ColumnVariant *>(&column);
        matches = variant && variant->getNumVariants() == 1
            && variant->getVariantByGlobalDiscriminator(DEFAULT_TYPE_VARIANT_DISCRIMINATOR).getName() == getSharedDataPathsAndDefaultTypeValues().second->getName();
    }

    if (!matches)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} for dynamic path {} in ColumnObject", column.getName(), path);
}

ColumnObject::ColumnObject(const ColumnObject & other)
    : COWHelper<IColumnHelper<ColumnObject>, ColumnObject>(other)
    , typed_paths(other.typed_paths)
    , dynamic_paths(other.dynamic_paths)
    , dynamic_paths_ptrs(other.dynamic_paths_ptrs)
    , default_type_dynamic_paths_ptrs(other.default_type_dynamic_paths_ptrs)
    , shared_data(other.shared_data)
    , default_path_type(other.default_path_type)
    , default_path_values_type(other.default_path_values_type)
    , default_path_values_serialization(other.default_path_values_serialization)
    , max_dynamic_paths(other.max_dynamic_paths)
    , max_dynamic_paths_upper_bound(other.max_dynamic_paths_upper_bound)
    , global_max_dynamic_paths(other.global_max_dynamic_paths)
    , max_dynamic_types(other.max_dynamic_types)
    , statistics(other.statistics)
    , dynamic_structure_id(other.dynamic_structure_id)
{
    /// We should update string_view in sorted_typed_paths and sorted_dynamic_paths so they
    /// point to the new strings in typed_paths and dynamic_paths.
    sorted_typed_paths.clear();
    for (const auto & [path, _] : typed_paths)
        sorted_typed_paths.emplace_back(path);
    std::sort(sorted_typed_paths.begin(), sorted_typed_paths.end());

    /// This is a shallow copy: the typed paths are still shared with `other`, so the non-const
    /// `WrappedPtr::get` would trip `chassert(use_count() == 1)`. Like `dynamic_paths_ptrs` above, the raw
    /// pointer cache aliases the shared children until `IColumn::mutate` replaces them through
    /// `forEachMutableSubcolumn`, which rebuilds this cache.
    sorted_typed_path_columns.clear();
    sorted_typed_path_columns.reserve(sorted_typed_paths.size());
    for (const auto & path : sorted_typed_paths)
        sorted_typed_path_columns.push_back(const_cast<IColumn *>(std::as_const(typed_paths).find(path)->second.get()));

    sorted_dynamic_paths.clear();
    for (const auto & [path, _] : dynamic_paths)
        sorted_dynamic_paths.emplace(path);

    rebuildSortedDynamicPathColumns();
}

void ColumnObject::rebuildSortedTypedPathColumns()
{
    sorted_typed_path_columns.clear();
    sorted_typed_path_columns.reserve(sorted_typed_paths.size());
    for (const auto & path : sorted_typed_paths)
        sorted_typed_path_columns.push_back(typed_paths.find(path)->second.get());
}

void ColumnObject::rebuildSortedDynamicPathColumns()
{
    sorted_dynamic_path_columns.clear();
    sorted_default_type_dynamic_path_columns.clear();
    if (!dynamic_structure_id)
        return;

    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        auto & sorted_columns = getSortedDynamicPathColumnsForMode<is_default_path_type>();
        const auto & ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        sorted_columns.reserve(sorted_dynamic_paths.size());
        for (const auto path : sorted_dynamic_paths)
            sorted_columns.emplace_back(path, ptrs.find(path)->second);
    });
}

void ColumnObject::unfixDynamicStructure()
{
    dynamic_structure_id = 0;
    sorted_dynamic_path_columns.clear();
    sorted_default_type_dynamic_path_columns.clear();
    insert_from_mappings.clear();
}

ColumnObject::Ptr ColumnObject::create(
    const UnorderedMapWithMemoryTracking<String, ColumnPtr> & typed_paths_,
    const UnorderedMapWithMemoryTracking<String, ColumnPtr> & dynamic_paths_,
    const ColumnPtr & shared_data_,
    size_t max_dynamic_paths_,
    size_t max_dynamic_paths_upper_bound_,
    size_t global_max_dynamic_paths_,
    size_t max_dynamic_types_,
    const ColumnObject::StatisticsPtr & statistics_,
    const DataTypePtr & default_path_type_,
    UInt64 dynamic_structure_id_)
{
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> mutable_typed_paths;
    mutable_typed_paths.reserve(typed_paths_.size());
    for (const auto & [path, column] : typed_paths_)
        mutable_typed_paths[path] = IColumn::mutate(column);

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> mutable_dynamic_paths;
    mutable_dynamic_paths.reserve(dynamic_paths_.size());
    for (const auto & [path, column] : dynamic_paths_)
        mutable_dynamic_paths[path] = IColumn::mutate(column);

    return ColumnObject::create(
        std::move(mutable_typed_paths),
        std::move(mutable_dynamic_paths),
        IColumn::mutate(shared_data_),
        max_dynamic_paths_,
        max_dynamic_paths_upper_bound_,
        global_max_dynamic_paths_,
        max_dynamic_types_,
        statistics_,
        default_path_type_,
        dynamic_structure_id_);
}

ColumnObject::MutablePtr ColumnObject::create(
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_,
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> dynamic_paths_,
    MutableColumnPtr shared_data_,
    size_t max_dynamic_paths_,
    size_t max_dynamic_paths_upper_bound_,
    size_t global_max_dynamic_paths_,
    size_t max_dynamic_types_,
    const ColumnObject::StatisticsPtr & statistics_,
    const DataTypePtr & default_path_type_,
    UInt64 dynamic_structure_id_)
{
    return Base::create(std::move(typed_paths_), std::move(dynamic_paths_), std::move(shared_data_), max_dynamic_paths_, max_dynamic_paths_upper_bound_, global_max_dynamic_paths_, max_dynamic_types_, statistics_, default_path_type_, dynamic_structure_id_);
}

ColumnObject::MutablePtr ColumnObject::create(UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_, size_t max_dynamic_paths_, size_t max_dynamic_types_, const DataTypePtr & default_path_type_)
{
    return Base::create(std::move(typed_paths_), max_dynamic_paths_, max_dynamic_types_, default_path_type_);
}

std::string ColumnObject::getName() const
{
    WriteBufferFromOwnString ss;
    ss << "Object(";
    ss << "max_dynamic_paths=" << global_max_dynamic_paths;
    ss << ", max_dynamic_types=" << max_dynamic_types;
    if (default_path_type)
        ss << ", DEFAULT PATH TYPE " << default_path_type->getName();
    for (const auto & path : sorted_typed_paths)
        ss << ", " << path << " " << typed_paths.find(path)->second->getName();
    ss << ")";
    return ss.str();
}

MutableColumnPtr ColumnObject::cloneEmpty() const
{
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> empty_typed_paths;
    empty_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        empty_typed_paths[path] = column->cloneEmpty();

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> empty_dynamic_paths;
    empty_dynamic_paths.reserve(dynamic_paths.size());
    for (const auto & [path, column] : dynamic_paths)
        empty_dynamic_paths[path] = column->cloneEmpty();

    return ColumnObject::create(
        std::move(empty_typed_paths),
        std::move(empty_dynamic_paths),
        shared_data->cloneEmpty(),
        max_dynamic_paths,
        max_dynamic_paths_upper_bound,
        global_max_dynamic_paths,
        max_dynamic_types,
        statistics,
        default_path_type,
        dynamic_structure_id);
}

MutableColumnPtr ColumnObject::cloneResized(size_t size) const
{
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> resized_typed_paths;
    resized_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        resized_typed_paths[path] = column->cloneResized(size);

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> resized_dynamic_paths;
    resized_dynamic_paths.reserve(dynamic_paths.size());
    for (const auto & [path, column] : dynamic_paths)
        resized_dynamic_paths[path] = column->cloneResized(size);

    return ColumnObject::create(
        std::move(resized_typed_paths),
        std::move(resized_dynamic_paths),
        shared_data->cloneResized(size),
        max_dynamic_paths,
        max_dynamic_paths_upper_bound,
        global_max_dynamic_paths,
        max_dynamic_types,
        statistics,
        default_path_type,
        dynamic_structure_id);
}

ColumnPtr ColumnObject::getDefaultTypeDynamicPathValuesColumn(const ColumnVariant & path_column)
{
    return path_column.getVariantPtrByGlobalDiscriminator(DEFAULT_TYPE_VARIANT_DISCRIMINATOR);
}

std::pair<const IColumn *, size_t> ColumnObject::getDefaultTypeDynamicPathValue(const ColumnVariant & path_column, size_t n)
{
    return {&path_column.getVariantByGlobalDiscriminator(DEFAULT_TYPE_VARIANT_DISCRIMINATOR), path_column.offsetAt(n)};
}

std::pair<ColumnPtr, size_t> ColumnObject::getDefaultTypeDynamicPathValuePtr(const ColumnPtr & path_column, size_t n)
{
    const auto & variant = assert_cast<const ColumnVariant &>(*path_column);
    if (variant.isNullAt(n))
        return {nullptr, 0};

    return {variant.getVariantPtrByGlobalDiscriminator(DEFAULT_TYPE_VARIANT_DISCRIMINATOR), variant.offsetAt(n)};
}

void ColumnObject::insertDefaultTypeDynamicPathValueFrom(ColumnVariant & path_column, const IColumn & src, size_t n)
{
    path_column.insertIntoVariantFrom(DEFAULT_TYPE_VARIANT_DISCRIMINATOR, src, n);
}

void ColumnObject::serializeDefaultTypeDynamicPathValueBinary(const ColumnVariant & path_column, size_t n, WriteBuffer & ostr, const FormatSettings & settings) const
{
    chassert(default_path_values_serialization);
    auto [val_column, val_row] = getDefaultTypeDynamicPathValue(path_column, n);
    default_path_values_serialization->serializeBinary(*val_column, val_row, ostr, settings);
}

void ColumnObject::deserializeDefaultTypeDynamicPathValueBinary(ColumnVariant & path_column, ReadBuffer & istr, const FormatSettings & settings) const
{
    chassert(default_path_values_serialization);
    path_column.deserializeBinaryIntoVariant(DEFAULT_TYPE_VARIANT_DISCRIMINATOR, default_path_values_serialization, istr, settings);
}

Field ColumnObject::operator[](size_t n) const
{
    /// Nesting is part of the value rather than of the query text, so no parser limit bounds it.
    checkStackSize();

    Object object;

    for (const auto & [path, column] : typed_paths)
        object[path] = (*column)[n];

    if (default_path_type)
    {
        for (const auto & [path, column] : default_type_dynamic_paths_ptrs)
        {
            if (!column->isNullAt(n))
            {
                auto [val_column, val_row] = getDefaultTypeDynamicPathValue(*column, n);
                object[path] = (*val_column)[val_row];
            }
        }

        const auto & shared_data_offsets = getSharedDataOffsets();
        const auto [shared_paths, shared_values] = getSharedDataPathsAndDefaultTypeValues();
        size_t start = shared_data_offsets[static_cast<ssize_t>(n) - 1];
        size_t end = shared_data_offsets[n];
        for (size_t i = start; i != end; ++i)
        {
            String path{shared_paths->getDataAt(i)};
            object[path] = (*shared_values)[i];
        }
        return object;
    }

    for (const auto & [path, column] : dynamic_paths_ptrs)
    {
        /// Output only non-null values from dynamic paths. We cannot distinguish cases when
        /// dynamic path has Null value and when it's absent in the row and consider them equivalent.
        if (!column->isNullAt(n))
            object[path] = (*column)[n];
    }

    const auto & shared_data_offsets = getSharedDataOffsets();
    const auto [shared_paths, shared_values] = getSharedDataPathsAndValues();
    size_t start = shared_data_offsets[static_cast<ssize_t>(n) - 1];
    size_t end = shared_data_offsets[n];
    for (size_t i = start; i != end; ++i)
    {
        String path{shared_paths->getDataAt(i)};
        auto value_data = shared_values->getDataAt(i);
        ReadBufferFromMemory buf(value_data);
        Field value;
        getDynamicSerialization()->deserializeBinary(value, buf, getDefaultFormatSettings());
        object[path] = value;
    }

    return object;
}

void ColumnObject::get(size_t n, Field & res) const
{
    res = (*this)[n];
}

void ColumnObject::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    if (options.notFull(name_buf))
        name_buf << '{';

    bool first = true;

    if (options.notFull(name_buf))
    {
        for (const auto & [path, column] : typed_paths)
        {
            if (!options.notFull(name_buf))
                break;

            if (first)
                first = false;
            else
                name_buf << ", ";
            writeDoubleQuoted(path, name_buf);
            column->getValueNameImpl(name_buf, n, options);
        }
    }

    if (options.notFull(name_buf))
    {
        dispatchDefaultPathType([&](auto is_default_path_type)
        {
            for (const auto & [path, column] : getDynamicPathsPtrsForMode<is_default_path_type>())
            {
                if (!options.notFull(name_buf))
                    break;

                /// Output only non-null values from dynamic paths. We cannot distinguish cases when
                /// dynamic path has Null value and when it's absent in the row and consider them equivalent.
                if (column->isNullAt(n))
                    continue;

                if (first)
                    first = false;
                else
                    name_buf << ", ";
                writeDoubleQuoted(path, name_buf);
                if constexpr (is_default_path_type)
                {
                    auto [val_column, val_row] = getDefaultTypeDynamicPathValue(*column, n);
                    val_column->getValueNameImpl(name_buf, val_row, options);
                }
                else
                {
                    column->getValueNameImpl(name_buf, n, options);
                }
            }
        });
    }

    if (options.notFull(name_buf))
    {
        const auto & shared_data_offsets = getSharedDataOffsets();
        size_t start = shared_data_offsets[static_cast<ssize_t>(n) - 1];
        size_t end = shared_data_offsets[n];
        const auto [shared_paths, shared_values] = getSharedDataPathsAndDefaultTypeValues();
        for (size_t i = start; i != end; ++i)
        {
            if (!options.notFull(name_buf))
                break;

            if (first)
                first = false;
            else
                name_buf << ", ";

            String path{shared_paths->getDataAt(i)};
            writeDoubleQuoted(path, name_buf);
            if (default_path_type)
            {
                shared_values->getValueNameImpl(name_buf, i, options);
                continue;
            }

            auto value_data = assert_cast<const ColumnString &>(*shared_values).getDataAt(i);
            ReadBufferFromMemory buf(value_data);
            auto decoded_type = decodeDataType(buf);

            if (isNothing(decoded_type))
            {
                name_buf << ": NULL";
                continue;
            }

            const auto column = decoded_type->createColumn();
            decoded_type->getDefaultSerialization()->deserializeBinary(*column, buf, getDefaultFormatSettings());

            column->getValueNameImpl(name_buf, 0, options);
        }
    }

    if (options.notFull(name_buf))
        name_buf << "}";
}

bool ColumnObject::isDefaultAt(size_t n) const
{
    for (const auto & [path, column] : typed_paths)
    {
        if (!column->isDefaultAt(n))
            return false;
    }

    const bool all_dynamic_default = dispatchDefaultPathType([&](auto is_default_path_type)
    {
        for (const auto & [_, column] : getDynamicPathsPtrsForMode<is_default_path_type>())
        {
            if (!column->isDefaultAt(n))
                return false;
        }
        return true;
    });
    if (!all_dynamic_default)
        return false;

    if (!shared_data->isDefaultAt(n))
        return false;

    return true;
}

UInt64 ColumnObject::getNumberOfDefaultRows() const
{
    /// Avoid the O(rows * paths) per-row virtual `isDefaultAt` calls of the IColumnHelper
    /// default: query each subcolumn's non-default rows once and union them in a bitmap.
    const size_t num_rows = size();
    if (num_rows == 0)
        return 0;

    PaddedPODArray<UInt8> non_default_anywhere;
    non_default_anywhere.resize_fill(num_rows);  /// zero-initialised via memset
    size_t num_non_default = 0;

    auto add_non_defaults_of = [&](const IColumn & column)
    {
        if (num_non_default == num_rows)
            return;

        /// The indices of the non-default rows of a subcolumn index the bitmap of `num_rows` entries.
        if (column.size() != num_rows)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Subcolumn of a JSON column has {} rows, but the column has {} rows", column.size(), num_rows);

        const size_t num_defaults_in_column = column.getNumberOfDefaultRows();
        if (num_defaults_in_column == num_rows)
            return;
        if (num_defaults_in_column == 0)
        {
            std::memset(non_default_anywhere.data(), 1, num_rows);
            num_non_default = num_rows;
            return;
        }

        IColumn::Offsets non_default_indices;
        column.getIndicesOfNonDefaultRows(non_default_indices, /*from=*/0, /*limit=*/0);
        for (UInt64 idx : non_default_indices)
        {
            if (!non_default_anywhere[idx])
            {
                non_default_anywhere[idx] = 1;
                ++num_non_default;
            }
        }
    };

    for (const auto & [path, column] : typed_paths)
        add_non_defaults_of(*column);

    forEachDynamicPath([&](std::string_view, const auto & column) { add_non_defaults_of(column); });

    add_non_defaults_of(*shared_data);

    return num_rows - num_non_default;
}

bool ColumnObject::hasOnlyTypeDefaults() const
{
    for (const auto & [path, column] : typed_paths)
    {
        if (!column->hasOnlyTypeDefaults())
            return false;
    }

    const bool all_dynamic_default = dispatchDefaultPathType([&](auto is_default_path_type)
    {
        for (const auto & [_, column] : getDynamicPathsPtrsForMode<is_default_path_type>())
        {
            if (!column->hasOnlyTypeDefaults())
                return false;
        }
        return true;
    });
    if (!all_dynamic_default)
        return false;

    return shared_data->hasOnlyTypeDefaults();
}

std::string_view ColumnObject::getDataAt(size_t) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getDataAt is not supported for {}", getName());
}

void ColumnObject::insertData(const char *, size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method insertData is not supported for {}", getName());
}

IColumn * ColumnObject::tryToAddNewDynamicPathImpl(std::string_view path)
{
    if (dynamic_paths.size() == max_dynamic_paths)
        return nullptr;

    auto new_dynamic_column = createDynamicPathColumn();
    new_dynamic_column->reserve(shared_data->capacity());
    new_dynamic_column->insertManyDefaults(size());
    auto it = dynamic_paths.emplace(path, std::move(new_dynamic_column)).first;
    if (default_path_type)
        default_type_dynamic_paths_ptrs.emplace(path, assert_cast<ColumnVariant *>(it->second.get()));
    else
        dynamic_paths_ptrs.emplace(path, assert_cast<ColumnDynamic *>(it->second.get()));
    sorted_dynamic_paths.insert(it->first);
    /// Invalidate statistics because they refer to the old set of dynamic paths.
    statistics.reset();
    return it->second.get();
}

ColumnDynamic * ColumnObject::tryToAddNewDynamicPath(std::string_view path)
{
    chassert(!default_path_type);
    auto * column = tryToAddNewDynamicPathImpl(path);
    return column ? assert_cast<ColumnDynamic *>(column) : nullptr;
}

ColumnVariant * ColumnObject::tryToAddNewDefaultTypeDynamicPath(std::string_view path)
{
    chassert(default_path_type);
    auto * column = tryToAddNewDynamicPathImpl(path);
    return column ? assert_cast<ColumnVariant *>(column) : nullptr;
}

void ColumnObject::addNewDynamicPath(std::string_view path, MutableColumnPtr column)
{
    if (dynamic_paths.size() == max_dynamic_paths)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add new dynamic path as the limit ({}) on dynamic paths is reached", max_dynamic_paths);

    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting specific column for dynamic path is allowed only for empty object column");

    checkDynamicPathColumn(path, *column);
    auto it = dynamic_paths.emplace(path, std::move(column)).first;
    if (default_path_type)
        default_type_dynamic_paths_ptrs.emplace(path, assert_cast<ColumnVariant *>(it->second.get()));
    else
        dynamic_paths_ptrs.emplace(path, assert_cast<ColumnDynamic *>(it->second.get()));
    sorted_dynamic_paths.insert(it->first);
}

void ColumnObject::addNewDynamicPath(std::string_view path)
{
    if (!tryToAddNewDynamicPathImpl(path))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add new dynamic path as the limit ({}) on dynamic paths is reached", max_dynamic_paths);
}

void ColumnObject::setMaxDynamicPaths(size_t max_dynamic_paths_)
{
    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting specific max_dynamic_paths parameter is allowed only for empty object column");

    unfixDynamicStructure();
    max_dynamic_paths = max_dynamic_paths_;
}

void ColumnObject::setMaxDynamicPathsUpperBound(size_t max_dynamic_paths_upper_bound_)
{
    /// Lowering the bound only restricts paths added later, so unlike max_dynamic_paths it doesn't
    /// require an empty column: the paths already present just have to fit under the new bound.
    if (max_dynamic_paths_upper_bound_ < dynamic_paths.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot set the upper bound on max_dynamic_paths to {}, the column already has {} dynamic paths",
            max_dynamic_paths_upper_bound_,
            dynamic_paths.size());

    /// The bound can only be narrowed: widening it back is exactly what it exists to prevent.
    if (max_dynamic_paths_upper_bound_ > max_dynamic_paths_upper_bound)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot raise the upper bound on max_dynamic_paths from {} to {}",
            max_dynamic_paths_upper_bound,
            max_dynamic_paths_upper_bound_);

    max_dynamic_paths_upper_bound = max_dynamic_paths_upper_bound_;
    max_dynamic_paths = std::min(max_dynamic_paths, max_dynamic_paths_upper_bound);
}

void ColumnObject::takeMaxDynamicPathsUpperBoundFrom(const ColumnObject & src)
{
    /// Paths already added cannot be taken back, so the bound cannot go below their number.
    size_t new_upper_bound = std::max(src.max_dynamic_paths_upper_bound, dynamic_paths.size());
    if (new_upper_bound >= max_dynamic_paths_upper_bound)
        return;

    max_dynamic_paths_upper_bound = new_upper_bound;
    max_dynamic_paths = std::min(max_dynamic_paths, new_upper_bound);
}

void ColumnObject::setDynamicPaths(const VectorWithMemoryTracking<String> & paths)
{
    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting specific max_dynamic_paths parameter is allowed only for empty object column");

    if (paths.size() > max_dynamic_paths)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set dynamic paths to Object column, the number of paths ({}) exceeds the limit ({})", paths.size(), max_dynamic_paths);

    /// Clear current dynamic structure if any.
    unfixDynamicStructure();
    dynamic_paths_ptrs.clear();
    default_type_dynamic_paths_ptrs.clear();
    dynamic_paths.clear();
    sorted_dynamic_paths.clear();

    size_t size = this->size();
    for (const auto & path : paths)
    {
        auto new_dynamic_column = createDynamicPathColumn();
        if (size)
            new_dynamic_column->insertManyDefaults(size);
        auto it = dynamic_paths.emplace(path, std::move(new_dynamic_column)).first;
        if (default_path_type)
            default_type_dynamic_paths_ptrs[path] = assert_cast<ColumnVariant *>(it->second.get());
        else
            dynamic_paths_ptrs[path] = assert_cast<ColumnDynamic *>(it->second.get());
        sorted_dynamic_paths.insert(it->first);
    }
}

void ColumnObject::setDynamicPaths(const VectorWithMemoryTracking<std::pair<String, ColumnPtr>> & paths)
{
    if (paths.size() > max_dynamic_paths)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set dynamic paths to Object column, the number of paths ({}) exceeds the limit ({})", paths.size(), max_dynamic_paths);

    if (dynamic_structure_id && !paths.empty())
    {
        if (!empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add dynamic paths to non-empty Object column with fixed dynamic structure");
        unfixDynamicStructure();
    }

    for (const auto & [path, column] : paths)
    {
        /// `column` may still be held by the caller (`use_count > 1`), so detach
        /// via `IColumn::mutate` before storing to satisfy the COW ownership
        /// invariant on the `WrappedPtr` in `dynamic_paths`.
        checkDynamicPathColumn(path, *column);
        auto it = dynamic_paths.emplace(path, IColumn::mutate(column)).first;
        if (default_path_type)
            default_type_dynamic_paths_ptrs[path] = assert_cast<ColumnVariant *>(it->second.get());
        else
            dynamic_paths_ptrs[path] = assert_cast<ColumnDynamic *>(it->second.get());
        sorted_dynamic_paths.insert(it->first);
    }

    /// Invalidate statistics because they refer to the old set of dynamic paths.
    if (!paths.empty())
        statistics.reset();
}

void ColumnObject::insert(const Field & x)
{
    const auto & object = x.safeGet<Object>();
    auto & shared_data_offsets = getSharedDataOffsets();
    auto [shared_data_paths, shared_data_values] = getSharedDataPathsAndDefaultTypeValues();
    size_t current_size = size();
    size_t prev_paths_size = shared_data_paths->size();
    size_t prev_values_size = shared_data_values->size();
    UnorderedSetWithMemoryTracking<String> new_dynamic_paths;

    auto restore_sizes = [&]()
    {
        for (auto & [_, column] : typed_paths)
            if (column->size() != current_size)
                column->popBack(column->size() - current_size);
        for (const auto & path : new_dynamic_paths)
        {
            if (default_path_type)
                default_type_dynamic_paths_ptrs.erase(path);
            else
                dynamic_paths_ptrs.erase(path);
            sorted_dynamic_paths.erase(path);
            dynamic_paths.erase(path);
        }
        forEachDynamicPath([&](auto & column)
        {
            if (column.size() != current_size)
                column.popBack(column.size() - current_size);
        });
        if (shared_data_paths->size() != prev_paths_size)
            shared_data_paths->popBack(shared_data_paths->size() - prev_paths_size);
        if (shared_data_values->size() != prev_values_size)
            shared_data_values->popBack(shared_data_values->size() - prev_values_size);
    };

    try
    {
        dispatchDefaultPathType([&](auto is_default_path_type)
        {
            auto & ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
            for (const auto & [path, value_field] : object)
            {
                if (auto typed_it = typed_paths.find(path); typed_it != typed_paths.end())
                {
                    typed_it->second->insert(value_field);
                }
                else if constexpr (is_default_path_type)
                {
                    if (value_field.isNull())
                        continue;
                    if (auto dynamic_it = ptrs.find(path); dynamic_it != ptrs.end())
                    {
                        insertDefaultTypeDynamicPathValue(*dynamic_it->second, [&](IColumn & col) { col.insert(value_field); return true; });
                    }
                    else if (auto * dynamic_path_column = tryToAddNewDefaultTypeDynamicPath(path))
                    {
                        new_dynamic_paths.insert(String(path));
                        insertDefaultTypeDynamicPathValue(*dynamic_path_column, [&](IColumn & col) { col.insert(value_field); return true; });
                    }
                    else
                    {
                        shared_data_values->insert(value_field);
                        shared_data_paths->insertData(path.data(), path.size());
                    }
                }
                else
                {
                    if (auto dynamic_it = ptrs.find(path); dynamic_it != ptrs.end())
                    {
                        dynamic_it->second->insert(value_field);
                    }
                    else if (auto * dynamic_path_column = tryToAddNewDynamicPath(path))
                    {
                        new_dynamic_paths.insert(String(path));
                        dynamic_path_column->insert(value_field);
                    }
                    else if (!value_field.isNull())
                    {
                        auto & values_str = assert_cast<ColumnString &>(*shared_data_values);
                        auto & values_chars = values_str.getChars();
                        {
                            WriteBufferFromVector<ColumnString::Chars> value_buf(values_chars, AppendModeTag());
                            getDynamicSerialization()->serializeBinary(value_field, value_buf, getDefaultFormatSettings());
                        }
                        values_str.getOffsets().push_back(values_chars.size());
                        shared_data_paths->insertData(path.data(), path.size());
                    }
                }
            }
        });
    }
    catch (...)
    {
        restore_sizes();
        throw;
    }

    shared_data_offsets.push_back(shared_data_paths->size());

    /// Fill all remaining typed and dynamic paths with default values.
    for (auto & [_, column] : typed_paths)
    {
        if (column->size() == current_size)
            column->insertDefault();
    }

    forEachDynamicPath([&](auto & column)
    {
        if (column.size() == current_size)
            column.insertDefault();
    });
}

bool ColumnObject::tryInsert(const Field & x)
{
    if (x.getType() != Field::Types::Which::Object)
        return false;

    const auto & object = x.safeGet<Object>();
    auto & shared_data_offsets = getSharedDataOffsets();
    auto [shared_data_paths, shared_data_values] = getSharedDataPathsAndDefaultTypeValues();
    size_t prev_size = size();
    size_t prev_paths_size = shared_data_paths->size();
    size_t prev_values_size = shared_data_values->size();
    UnorderedSetWithMemoryTracking<String> new_dynamic_paths;
    auto restore_sizes = [&]()
    {
        for (auto & [_, column] : typed_paths)
        {
            if (column->size() != prev_size)
                column->popBack(column->size() - prev_size);
        }

        for (const auto & path : new_dynamic_paths)
        {
            if (default_path_type)
                default_type_dynamic_paths_ptrs.erase(path);
            else
                dynamic_paths_ptrs.erase(path);
            sorted_dynamic_paths.erase(path);
            dynamic_paths.erase(path);
        }

        forEachDynamicPath([&](auto & column)
        {
            if (column.size() != prev_size)
                column.popBack(column.size() - prev_size);
        });

        if (shared_data_paths->size() != prev_paths_size)  /// NOLINT(clang-analyzer-core.NullDereference)
            shared_data_paths->popBack(shared_data_paths->size() - prev_paths_size);
        if (shared_data_values->size() != prev_values_size)
            shared_data_values->popBack(shared_data_values->size() - prev_values_size);
    };

    const bool ok = dispatchDefaultPathType([&](auto is_default_path_type) -> bool
    {
        auto & ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        for (const auto & [path, value_field] : object)
        {
            if (auto typed_it = typed_paths.find(path); typed_it != typed_paths.end())
            {
                if (!typed_it->second->tryInsert(value_field))
                    return false;
            }
            else if constexpr (is_default_path_type)
            {
                if (value_field.isNull())
                    continue;
                if (auto dynamic_it = ptrs.find(path); dynamic_it != ptrs.end())
                {
                    if (!insertDefaultTypeDynamicPathValue(*dynamic_it->second, [&](IColumn & col) { return col.tryInsert(value_field); }))
                        return false;
                }
                else if (auto * dynamic_path_column = tryToAddNewDefaultTypeDynamicPath(path))
                {
                    new_dynamic_paths.insert(String(path));
                    if (!insertDefaultTypeDynamicPathValue(*dynamic_path_column, [&](IColumn & col) { return col.tryInsert(value_field); }))
                        return false;
                }
                else
                {
                    if (!shared_data_values->tryInsert(value_field))
                        return false;
                    shared_data_paths->insertData(path.data(), path.size());
                }
            }
            else
            {
                if (auto dynamic_it = ptrs.find(path); dynamic_it != ptrs.end())
                {
                    if (!dynamic_it->second->tryInsert(value_field))
                        return false;
                }
                else if (auto * dynamic_path_column = tryToAddNewDynamicPath(path))
                {
                    new_dynamic_paths.insert(String(path));
                    if (!dynamic_path_column->tryInsert(value_field))
                        return false;
                }
                else if (!value_field.isNull())
                {
                    WriteBufferFromOwnString value_buf;
                    getDynamicSerialization()->serializeBinary(value_field, value_buf, getDefaultFormatSettings());
                    shared_data_paths->insertData(path.data(), path.size());
                    assert_cast<ColumnString &>(*shared_data_values).insertData(value_buf.str().data(), value_buf.str().size());
                }
            }
        }
        return true;
    });

    if (!ok)
    {
        restore_sizes();
        return false;
    }

    shared_data_offsets.push_back(shared_data_paths->size());

    for (auto & [_, column] : typed_paths)
    {
        if (column->size() == prev_size)
            column->insertDefault();
    }

    forEachDynamicPath([&](auto & column)
    {
        if (column.size() == prev_size)
            column.insertDefault();
    });

    return true;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnObject::insertFrom(const IColumn & src, size_t n)
#else
void ColumnObject::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    const auto & src_object_column = assert_cast<const ColumnObject &>(src);

    /// A limit that parsing settings put on the source instance rather than on the type has to
    /// travel with the data, so that aggregating parsed data cannot widen it back.
    takeMaxDynamicPathsUpperBoundFrom(src_object_column);

    /// First, insert typed paths, they must be the same for both columns.
    for (const auto & [path, column] : src_object_column.typed_paths)
        typed_paths[path]->insertFrom(*column, n);

    if (dynamic_structure_id && src_object_column.dynamic_structure_id)
    {
        insertDynamicPathsAndSharedDataFromFixedStructure(src_object_column, n, 1);
        return;
    }

    /// Second, insert dynamic paths and extend them if needed.
    /// We can reach the limit of dynamic paths, and in this case
    /// the rest of dynamic paths will be inserted into shared data.
    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        using DynamicColumnPtr = std::conditional_t<is_default_path_type, const ColumnVariant *, const ColumnDynamic *>;
        VectorWithMemoryTracking<std::pair<std::string_view, DynamicColumnPtr>> src_dynamic_paths_for_shared_data;
        auto & dst_ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        for (const auto & [path, column] : src_object_column.getDynamicPathsPtrsForMode<is_default_path_type>())
        {
            if (auto it = dst_ptrs.find(path); it != dst_ptrs.end())
                it->second->insertFrom(*column, n);
            else if (auto * dynamic_path_column = tryToAddNewDynamicPathForMode<is_default_path_type>(path))
                dynamic_path_column->insertFrom(*column, n);
            else
                src_dynamic_paths_for_shared_data.emplace_back(path, column);
        }

        /// Finally, insert paths from shared data.
        /// If limit on dynamic paths is reached and set of dynamic paths is the same for both source
        /// and destination columns, we can insert into shared data from source shared data directly.
        if (!canAddNewDynamicPath() && sorted_dynamic_paths == src_object_column.sorted_dynamic_paths)
        {
            shared_data->insertFrom(*src_object_column.shared_data, n);
        }
        /// Otherwise we might need to insert dynamic paths into shared data and vice versa.
        else
        {
            /// Paths in shared data are sorted, so paths from src_dynamic_paths_for_shared_data should be inserted properly
            /// to keep paths sorted. Let's sort them in advance.
            std::sort(src_dynamic_paths_for_shared_data.begin(), src_dynamic_paths_for_shared_data.end());
            insertFromSharedDataAndFillRemainingDynamicPaths<is_default_path_type>(
                src_object_column,
                src_dynamic_paths_for_shared_data,
                [&](const auto & callback)
                {
                    for (auto & [_, column] : dst_ptrs)
                        callback(*column);
                },
                n,
                1);
        }
    });
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnObject::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnObject::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    if (length == 0)
        return;

    if (start + length > src.size())
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "Parameter out of bound in ColumnObject::insertRangeFrom method.");

    /// TODO: try to parallelize doInsertRangeFrom over typed/dynamic paths if it makes sense.
    const auto & src_object_column = assert_cast<const ColumnObject &>(src);

    /// See the comment in `insertFrom`.
    takeMaxDynamicPathsUpperBoundFrom(src_object_column);

    /// First, insert typed paths, they must be the same for both columns.
    for (const auto & [path, column] : src_object_column.typed_paths)
        typed_paths[path]->insertRangeFrom(*column, start, length);

    if (dynamic_structure_id && src_object_column.dynamic_structure_id)
    {
        insertDynamicPathsAndSharedDataFromFixedStructure(src_object_column, start, length);
        return;
    }

    /// Second, insert dynamic paths and extend them if needed.
    /// We can reach the limit of dynamic paths, and in this case
    /// the rest of dynamic paths will be inserted into shared data.
    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        using DynamicColumnPtr = std::conditional_t<is_default_path_type, const ColumnVariant *, const ColumnDynamic *>;
        VectorWithMemoryTracking<std::pair<std::string_view, DynamicColumnPtr>> src_dynamic_paths_for_shared_data;
        auto & dst_ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        for (const auto & [path, column] : src_object_column.getDynamicPathsPtrsForMode<is_default_path_type>())
        {
            if (auto it = dst_ptrs.find(path); it != dst_ptrs.end())
                it->second->insertRangeFrom(*column, start, length);
            else if (auto * dynamic_path_column = tryToAddNewDynamicPathForMode<is_default_path_type>(path))
                dynamic_path_column->insertRangeFrom(*column, start, length);
            else
                src_dynamic_paths_for_shared_data.emplace_back(path, column);
        }

        /// Finally, insert paths from shared data.
        /// If limit on dynamic paths is reached and set of dynamic paths is the same for both source
        /// and destination columns, we can insert into shared data from source shared data directly.
        if (!canAddNewDynamicPath() && sorted_dynamic_paths == src_object_column.sorted_dynamic_paths)
        {
            shared_data->insertRangeFrom(*src_object_column.shared_data, start, length);
        }
        /// Otherwise we might need to insert dynamic paths into shared data and vice versa.
        else
        {
            /// See the comment in `insertFrom`.
            std::sort(src_dynamic_paths_for_shared_data.begin(), src_dynamic_paths_for_shared_data.end());
            insertFromSharedDataAndFillRemainingDynamicPaths<is_default_path_type>(
                src_object_column,
                src_dynamic_paths_for_shared_data,
                [&](const auto & callback)
                {
                    for (auto & [_, column] : dst_ptrs)
                        callback(*column);
                },
                start,
                length);
        }
    });
}

const ColumnObject::InsertFromMapping & ColumnObject::getInsertFromMapping(const ColumnObject & src_object_column)
{
    if (auto it = insert_from_mappings.find(src_object_column.dynamic_structure_id); it != insert_from_mappings.end())
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        if (it->second != buildInsertFromMapping(src_object_column))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cached mapping of dynamic paths doesn't match the dynamic structures of Object columns");
#endif
        return it->second;
    }

    if (insert_from_mappings.size() >= MAX_INSERT_FROM_MAPPINGS)
        insert_from_mappings.clear();

    return insert_from_mappings.emplace(src_object_column.dynamic_structure_id, buildInsertFromMapping(src_object_column)).first->second;
}

ColumnObject::InsertFromMapping ColumnObject::buildInsertFromMapping(const ColumnObject & src_object_column) const
{
    /// Both lists of dynamic paths are sorted, so merge them.
    return dispatchDefaultPathType([&](auto is_default_path_type)
    {
        const auto & dst_columns = getSortedDynamicPathColumnsForMode<is_default_path_type>();
        const auto & src_columns = src_object_column.getSortedDynamicPathColumnsForMode<is_default_path_type>();
        InsertFromMapping mapping;
        size_t src_pos = 0;
        size_t pos = 0;
        while (src_pos != src_columns.size() || pos != dst_columns.size())
        {
            if (pos == dst_columns.size()
                || (src_pos != src_columns.size() && src_columns[src_pos].first < dst_columns[pos].first))
            {
                mapping.src_dynamic_paths_for_shared_data.push_back(src_pos);
                ++src_pos;
            }
            else if (src_pos == src_columns.size() || dst_columns[pos].first < src_columns[src_pos].first)
            {
                mapping.dynamic_paths_missing_in_src.push_back(pos);
                ++pos;
            }
            else
            {
                mapping.common_dynamic_paths.emplace_back(src_pos, pos);
                ++src_pos;
                ++pos;
            }
        }

        return mapping;
    });
}

void ColumnObject::insertDynamicPathsAndSharedDataFromFixedStructure(const ColumnObject & src_object_column, size_t start, size_t length)
{
    const auto & mapping = getInsertFromMapping(src_object_column);
    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        auto & dst_columns = getSortedDynamicPathColumnsForMode<is_default_path_type>();
        const auto & src_columns = src_object_column.getSortedDynamicPathColumnsForMode<is_default_path_type>();

        if (length == 1)
        {
            for (const auto & [src_pos, pos] : mapping.common_dynamic_paths)
                dst_columns[pos].second->insertFrom(*src_columns[src_pos].second, start);
        }
        else
        {
            for (const auto & [src_pos, pos] : mapping.common_dynamic_paths)
                dst_columns[pos].second->insertRangeFrom(*src_columns[src_pos].second, start, length);
        }

        /// With the same dynamic paths, no path moves between dynamic paths and shared data.
        if (mapping.sameDynamicPaths())
        {
            if (length == 1)
                shared_data->insertFrom(*src_object_column.shared_data, start);
            else
                shared_data->insertRangeFrom(*src_object_column.shared_data, start, length);
            return;
        }

        using SortedColumnsType = std::decay_t<decltype(src_columns)>;
        insertFromSharedDataAndFillRemainingDynamicPaths<is_default_path_type>(
            src_object_column,
            ColumnsAtPositions<SortedColumnsType>{src_columns, mapping.src_dynamic_paths_for_shared_data},
            /// Our dynamic paths that are dynamic paths in the source are already filled.
            [&](const auto & callback)
            {
                for (size_t pos : mapping.dynamic_paths_missing_in_src)
                    callback(*dst_columns[pos].second);
            },
            start,
            length);
    });
}

template <bool with_default_path_type>
void ColumnObject::insertDynamicPathIntoSharedData(ColumnString & shared_data_paths, IColumn & shared_data_values, std::string_view path, const IColumn & column, size_t n) const
{
    if constexpr (with_default_path_type)
    {
        const auto & variant = assert_cast<const ColumnVariant &>(column);
        if (variant.isNullAt(n))
            return;

        shared_data_paths.insertData(path.data(), path.size());
        auto [val_column, val_row] = getDefaultTypeDynamicPathValue(variant, n);
        shared_data_values.insertFrom(*val_column, val_row);
    }
    else
    {
        serializePathAndValueIntoSharedData(&shared_data_paths, assert_cast<ColumnString *>(&shared_data_values), path, assert_cast<const ColumnDynamic &>(column), n);
    }
}

template <bool with_default_path_type, typename SrcDynamicPathsForSharedData, typename ForEachDynamicPathToFill>
void ColumnObject::insertFromSharedDataAndFillRemainingDynamicPaths(
    const ColumnObject & src_object_column,
    const SrcDynamicPathsForSharedData & src_dynamic_paths_for_shared_data,
    ForEachDynamicPathToFill && for_each_dynamic_path_to_fill,
    size_t start,
    size_t length)
{
    /// Check if src object doesn't have any paths in shared data in specified range.
    /// The offsets of the source are not kept in a variable across the insertion,
    /// because the source can be this column, and then the insertion moves them.
    if (auto src_shared_data_offsets = src_object_column.getSharedDataOffsets();
        src_shared_data_offsets[static_cast<ssize_t>(start) - 1] == src_shared_data_offsets[static_cast<ssize_t>(start) + length - 1])
    {
        size_t current_size = size();

        /// If no src dynamic columns should be inserted into shared data, insert defaults.
        if (src_dynamic_paths_for_shared_data.empty())
        {
            shared_data->insertManyDefaults(length);
        }
        /// Otherwise insert required src dynamic columns into shared data.
        else
        {
            auto [shared_data_paths, shared_data_values] = getSharedDataPathsAndDefaultTypeValues();
            auto & shared_data_offsets = getSharedDataOffsets();
            for (size_t i = start; i != start + length; ++i)
            {
                /// Paths in src_dynamic_paths_for_shared_data are already sorted.
                for (size_t j = 0; j != src_dynamic_paths_for_shared_data.size(); ++j)
                {
                    const auto & [path, column] = src_dynamic_paths_for_shared_data[j];
                    insertDynamicPathIntoSharedData<with_default_path_type>(*shared_data_paths, *shared_data_values, path, *column, i);
                }
                shared_data_offsets.push_back(shared_data_paths->size());
            }
        }

        /// Insert default values in all remaining dynamic paths.
        for_each_dynamic_path_to_fill([&](auto & column)
        {
            if (column.size() == current_size)
                column.insertManyDefaults(length);
        });
        return;
    }

    /// Src object column contains some paths in shared data in specified range.
    /// Iterate over this range and insert all required paths into shared data or dynamic paths.
    const auto [src_shared_data_paths, src_shared_data_values] = [&]()
    {
        if constexpr (with_default_path_type)
            return src_object_column.getSharedDataPathsAndDefaultTypeValues();
        else
            return src_object_column.getSharedDataPathsAndValues();
    }();
    const auto [shared_data_paths, shared_data_values] = [&]()
    {
        if constexpr (with_default_path_type)
            return getSharedDataPathsAndDefaultTypeValues();
        else
            return getSharedDataPathsAndValues();
    }();
    auto & shared_data_offsets = getSharedDataOffsets();
    for (size_t row = start; row != start + length; ++row)
    {
        size_t current_size = shared_data_offsets.size();
        /// Use separate index to iterate over sorted src_dynamic_paths_for_shared_data.
        size_t src_dynamic_paths_for_shared_data_index = 0;
        auto src_shared_data_offsets = src_object_column.getSharedDataOffsets();
        size_t offset = src_shared_data_offsets[static_cast<ssize_t>(row) - 1];
        size_t end = src_shared_data_offsets[row];
        for (size_t i = offset; i != end; ++i)
        {
            auto path = src_shared_data_paths->getDataAt(i);
            /// Check if we have this path in dynamic paths.
            auto & dst_ptrs = getDynamicPathsPtrsForMode<with_default_path_type>();
            typename std::decay_t<decltype(dst_ptrs)>::mapped_type target_dynamic_column = nullptr;
            if (auto it = dst_ptrs.find(path); it != dst_ptrs.end())
            {
                if (it->second->size() != current_size)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of dynamic path {}: {} != {}", path, it->second->size(), current_size);
                target_dynamic_column = it->second;
            }
            else
            {
                target_dynamic_column = tryToAddNewDynamicPathForMode<with_default_path_type>(path);
            }

            if (target_dynamic_column)
            {
                if constexpr (with_default_path_type)
                    insertDefaultTypeDynamicPathValueFrom(*target_dynamic_column, *src_shared_data_values, i);
                else
                    deserializeValueFromSharedData(src_shared_data_values, i, *target_dynamic_column);
                continue;
            }

            /// Before inserting this path into shared data check if we need to
            /// insert dynamic paths from src_dynamic_paths_for_shared_data before.
            while (src_dynamic_paths_for_shared_data_index < src_dynamic_paths_for_shared_data.size()
                   && src_dynamic_paths_for_shared_data[src_dynamic_paths_for_shared_data_index].first < path)
            {
                const auto & [src_dynamic_path, src_dynamic_path_column] = src_dynamic_paths_for_shared_data[src_dynamic_paths_for_shared_data_index];
                insertDynamicPathIntoSharedData<with_default_path_type>(*shared_data_paths, *shared_data_values, src_dynamic_path, *src_dynamic_path_column, row);
                ++src_dynamic_paths_for_shared_data_index;
            }

            /// Insert path and value from src shared data to our shared data.
            shared_data_paths->insertFrom(*src_shared_data_paths, i);
            shared_data_values->insertFrom(*src_shared_data_values, i);
        }

        /// Insert remaining dynamic paths from src_dynamic_paths_for_shared_data.
        for (; src_dynamic_paths_for_shared_data_index != src_dynamic_paths_for_shared_data.size(); ++src_dynamic_paths_for_shared_data_index)
        {
            const auto & [src_dynamic_path, src_dynamic_path_column] = src_dynamic_paths_for_shared_data[src_dynamic_paths_for_shared_data_index];
            insertDynamicPathIntoSharedData<with_default_path_type>(*shared_data_paths, *shared_data_values, src_dynamic_path, *src_dynamic_path_column, row);
        }

        shared_data_offsets.push_back(shared_data_paths->size());

        /// Insert default value in all remaining dynamic paths.
        for_each_dynamic_path_to_fill([&](auto & column)
        {
            if (column.size() == current_size)
                column.insertDefault();
        });
    }
}

void ColumnObject::serializePathAndValueIntoSharedData(ColumnString * shared_data_paths, ColumnString * shared_data_values, std::string_view path, const ColumnDynamic & column, size_t n)
{
    /// Don't store Null values in shared data. We consider Null value equivalent to the absence
    /// of this path in the row because we cannot distinguish these 2 cases for dynamic paths.
    if (column.isNullAt(n))
        return;

    shared_data_paths->insertData(path.data(), path.size());
    auto & shared_data_values_chars = shared_data_values->getChars();
    {
        WriteBufferFromVector<ColumnString::Chars> value_buf(shared_data_values_chars, AppendModeTag());
        getDynamicSerialization()->serializeBinary(column, n, value_buf, getDefaultFormatSettings());
    }
    shared_data_values->getOffsets().push_back(shared_data_values_chars.size());
}

void ColumnObject::deserializeValueFromSharedData(const ColumnString * shared_data_values, size_t n, IColumn & column)
{
    auto value_data = shared_data_values->getDataAt(n);
    ReadBufferFromMemory buf(value_data);
    getDynamicSerialization()->deserializeBinary(column, buf, getDefaultFormatSettings());
}

void ColumnObject::insertDefault()
{
    /// Exception-safe: if some sub-column's insertDefault throws (e.g. on a memory limit),
    /// roll back the sub-columns that were already modified, otherwise the object is left
    /// with sub-columns of different sizes and popBack would over-pop the shorter ones.
    size_t prev_size = size();
    try
    {
        for (auto & [_, column] : typed_paths)
            column->insertDefault();
        forEachDynamicPath([](std::string_view, auto & column) { column.insertDefault(); });
        shared_data->insertDefault();
    }
    catch (...)
    {
        for (auto & [_, column] : typed_paths)
            if (column->size() > prev_size)
                column->popBack(column->size() - prev_size);
        forEachDynamicPath([&](std::string_view, auto & column)
        {
            if (column.size() > prev_size)
                column.popBack(column.size() - prev_size);
        });
        if (shared_data->size() > prev_size)
            shared_data->popBack(shared_data->size() - prev_size);
        throw;
    }
}

void ColumnObject::insertManyDefaults(size_t length)
{
    size_t prev_size = size();
    try
    {
        for (auto & [_, column] : typed_paths)
            column->insertManyDefaults(length);
        forEachDynamicPath([&](std::string_view, auto & column) { column.insertManyDefaults(length); });
        shared_data->insertManyDefaults(length);
    }
    catch (...)
    {
        for (auto & [_, column] : typed_paths)
            if (column->size() > prev_size)
                column->popBack(column->size() - prev_size);
        forEachDynamicPath([&](std::string_view, auto & column)
        {
            if (column.size() > prev_size)
                column.popBack(column.size() - prev_size);
        });
        if (shared_data->size() > prev_size)
            shared_data->popBack(shared_data->size() - prev_size);
        throw;
    }
}

void ColumnObject::popBack(size_t n)
{
    for (auto & [_, column] : typed_paths)
        column->popBack(n);
    forEachDynamicPath([&](std::string_view, auto & column) { column.popBack(n); });
    shared_data->popBack(n);
}

ColumnCheckpointPtr ColumnObject::getCheckpoint() const
{
    auto get_checkpoints = [](const auto & columns)
    {
        ColumnObjectCheckpoint::CheckpointsMap checkpoints;
        for (const auto & [name, column] : columns)
            checkpoints[name] = column->getCheckpoint();

        return checkpoints;
    };

    return std::make_shared<ColumnObjectCheckpoint>(
        size(),
        get_checkpoints(typed_paths),
        default_path_type ? get_checkpoints(default_type_dynamic_paths_ptrs) : get_checkpoints(dynamic_paths_ptrs),
        shared_data->getCheckpoint());
}

void ColumnObject::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    auto & object_checkpoint = assert_cast<ColumnObjectCheckpoint &>(checkpoint);

    auto update_checkpoints = [&](const auto & columns_map, auto & checkpoints_map)
    {
        for (const auto & [name, column] : columns_map)
        {
            auto & nested = checkpoints_map[name];
            if (!nested)
                nested = column->getCheckpoint();
            else
                column->updateCheckpoint(*nested);
        }
    };

    checkpoint.size = size();
    update_checkpoints(typed_paths, object_checkpoint.typed_paths);
    update_checkpoints(dynamic_paths, object_checkpoint.dynamic_paths);
    shared_data->updateCheckpoint(*object_checkpoint.shared_data);
}

void ColumnObject::rollback(const ColumnCheckpoint & checkpoint)
{
    const auto & object_checkpoint = assert_cast<const ColumnObjectCheckpoint &>(checkpoint);

    if (dynamic_structure_id)
    {
        for (const auto & [path, _] : dynamic_paths)
        {
            if (!object_checkpoint.dynamic_paths.contains(path))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot rollback Object column with fixed dynamic structure to a checkpoint without dynamic path {}", path);
        }
    }

    auto rollback_columns = [&](auto & columns_map, const auto & checkpoints_map, bool is_dynamic_paths)
    {
        NameSet names_to_remove;

        /// Rollback subcolumns and remove paths that were not in checkpoint.
        for (auto & [name, column] : columns_map)
        {
            auto it = checkpoints_map.find(name);
            if (it == checkpoints_map.end())
                names_to_remove.insert(name);
            else
                column->rollback(*it->second);
        }

        for (const auto & name : names_to_remove)
        {
            if (is_dynamic_paths)
            {
                if (default_path_type)
                    default_type_dynamic_paths_ptrs.erase(name);
                else
                    dynamic_paths_ptrs.erase(name);
                sorted_dynamic_paths.erase(name);
            }

            columns_map.erase(name);
        }
    };

    rollback_columns(typed_paths, object_checkpoint.typed_paths, false);
    rollback_columns(dynamic_paths, object_checkpoint.dynamic_paths, true);
    shared_data->rollback(*object_checkpoint.shared_data);
}

std::string_view ColumnObject::serializeValueIntoArena(size_t n, Arena & arena, const char *& begin, const IColumn::SerializationSettings * settings) const
{
    std::string_view res;
    /// First serialize values from typed paths in sorted order. They are the same for all instances of this column.
    for (auto path : sorted_typed_paths)
    {
        auto data_ref = typed_paths.find(path)->second->serializeValueIntoArena(n, arena, begin, settings);
        res = std::string_view{data_ref.data() - res.size(), res.size() + data_ref.size()};
    }

    /// Second, serialize paths and values in binary format from dynamic paths and shared data in sorted by path order.
    serializeDynamicPathsAndSharedDataIntoArena(n, arena, begin, res);
    return res;
}

void ColumnObject::serializeDynamicPathsAndSharedDataIntoArena(size_t n, Arena & arena, const char *& begin, std::string_view & res) const
{
    /// Calculate total number of paths to serialize and write it.
    const auto & shared_data_offsets = getSharedDataOffsets();
    size_t offset = shared_data_offsets[static_cast<ssize_t>(n) - 1];
    size_t end = shared_data_offsets[static_cast<ssize_t>(n)];
    size_t num_paths = (end - offset);

    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        const auto & ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        /// Don't serialize Nulls from dynamic paths.
        for (const auto & [_, column] : ptrs)
            num_paths += !column->isNullAt(n);

        char * pos = arena.allocContinue(sizeof(size_t), begin);
        unalignedStoreLittleEndian<size_t>(pos, num_paths);
        res = std::string_view{pos - res.size(), res.size() + sizeof(size_t)};

        auto serialize_dynamic_path = [&](std::string_view path_name) ALWAYS_INLINE
        {
            const auto * dynamic_column = ptrs.find(path_name)->second;
            if (!dynamic_column->isNullAt(n))
            {
                WriteBufferFromOwnString buf;
                if constexpr (is_default_path_type)
                    serializeDefaultTypeDynamicPathValueBinary(*dynamic_column, n, buf, getDefaultFormatSettings());
                else
                    getDynamicSerialization()->serializeBinary(*dynamic_column, n, buf, getDefaultFormatSettings());
                serializePathAndValueIntoArena(arena, begin, path_name, buf.str(), res);
            }
        };

        auto dynamic_paths_it = sorted_dynamic_paths.begin();
        auto [shared_data_paths, shared_data_values] = [&]()
        {
            if constexpr (is_default_path_type)
                return getSharedDataPathsAndDefaultTypeValues();
            else
                return getSharedDataPathsAndValues();
        }();

        for (size_t i = offset; i != end; ++i)
        {
            auto path = shared_data_paths->getDataAt(i);
            /// Paths in shared data are sorted. Serialize all paths from dynamic paths that go before this path in sorted order.
            while (dynamic_paths_it != sorted_dynamic_paths.end() && *dynamic_paths_it < path)
            {
                serialize_dynamic_path(*dynamic_paths_it);
                ++dynamic_paths_it;
            }
            if constexpr (is_default_path_type)
            {
                WriteBufferFromOwnString buf;
                default_path_values_serialization->serializeBinary(*shared_data_values, i, buf, getDefaultFormatSettings());
                serializePathAndValueIntoArena(arena, begin, std::string_view(path), buf.str(), res);
            }
            else
            {
                serializePathAndValueIntoArena(arena, begin, std::string_view(path), shared_data_values->getDataAt(i), res);
            }
        }

        /// Serialize all remaining paths in dynamic paths.
        for (; dynamic_paths_it != sorted_dynamic_paths.end(); ++dynamic_paths_it)
            serialize_dynamic_path(*dynamic_paths_it);
    });
}

void ColumnObject::serializePathAndValueIntoArena(DB::Arena & arena, const char *& begin, std::string_view path, std::string_view value, std::string_view & res) const
{
    size_t value_size = value.size();
    size_t path_size = path.size();
    char * pos = arena.allocContinue(sizeof(size_t) + path_size + sizeof(size_t) + value_size, begin);
    unalignedStoreLittleEndian<size_t>(pos, path_size);
    memcpy(pos + sizeof(size_t), path.data(), path_size);
    unalignedStoreLittleEndian<size_t>(pos + sizeof(size_t) + path_size, value_size);
    memcpy(pos + sizeof(size_t) + path_size + sizeof(size_t), value.data(), value_size);
    res = std::string_view{pos - res.size(), res.size() + sizeof(size_t) + path_size + sizeof(size_t) + value_size};
}

void ColumnObject::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    /// First deserialize typed paths. They come first.
    for (auto path : sorted_typed_paths)
        typed_paths.find(path)->second->deserializeAndInsertFromArena(in, settings);

    /// Second deserialize all other paths and values and insert them into dynamic paths or shared data.
    deserializeDynamicPathsAndSharedDataFromArena(in);
}

void ColumnObject::deserializeDynamicPathsAndSharedDataFromArena(ReadBuffer & in)
{
    size_t current_size = size();
    size_t num_paths = 0;
    readBinaryLittleEndian<size_t>(num_paths, in);

    const auto [shared_data_paths, shared_data_values] = getSharedDataPathsAndDefaultTypeValues();
    const size_t shared_data_row_start = shared_data_paths->size();
    for (size_t i = 0; i != num_paths; ++i)
    {
        size_t path_size = 0;
        readBinaryLittleEndian<size_t>(path_size, in);

        if (in.available() < path_size)
            throw Exception(
                ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF,
                "Attempt to read {} bytes for the path size, but only {} bytes are available",
                path_size,
                in.available());
        std::string_view path(in.position(), path_size);
        in.ignore(path_size);

        /// Deserialize binary value and try to insert it to dynamic paths or shared data.
        size_t value_size = 0;
        readBinaryLittleEndian<size_t>(value_size, in);
        if (in.available() < value_size)
            throw Exception(
                ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF,
                "Attempt to read {} bytes for the value size, but only {} bytes are available",
                value_size,
                in.available());

        /// `serializeDynamicPathsAndSharedDataIntoArena` writes every path of a row once. A path repeated
        /// in the row would get several values in a column of a dynamic path, or break the order of shared data.
        /// Typed paths are deserialized before, so a typed path here would be a second value of it.
        if (typed_paths.contains(path))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Typed path '{}' in dynamic paths of a serialized value of JSON column", path);

        /// The value takes exactly `value_size` bytes, as written by `serializeDynamicPathsAndSharedDataIntoArena`.
        auto deserialize_dynamic_value = [&](IColumn & column)
        {
            const size_t value_start = in.count();
            if (default_path_type)
                deserializeDefaultTypeDynamicPathValueBinary(assert_cast<ColumnVariant &>(column), in, getDefaultFormatSettings());
            else
                getDynamicSerialization()->deserializeBinary(column, in, getDefaultFormatSettings());
            const size_t read_size = in.count() - value_start;
            if (read_size != value_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The value of path '{}' in a serialized value of JSON column has {} bytes, but its size is {}",
                    path, read_size, value_size);
        };

        /// Check if we have this path in dynamic paths.
        if (auto dynamic_it = dynamic_paths.find(path); dynamic_it != dynamic_paths.end())
        {
            if (dynamic_it->second->size() != current_size)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Duplicate path '{}' in a serialized value of JSON column", path);
            deserialize_dynamic_value(*dynamic_it->second);
        }
        /// Try to add a new dynamic path.
        else if (auto * dynamic_path_column = tryToAddNewDynamicPathImpl(path))
        {
            deserialize_dynamic_value(*dynamic_path_column);
        }
        /// Limit on dynamic paths is reached, add this path to shared data.
        /// Serialized paths are sorted, so we can insert right away.
        else
        {
            if (shared_data_paths->size() > shared_data_row_start && shared_data_paths->getDataAt(shared_data_paths->size() - 1) >= path)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Paths of a serialized value of JSON column are not sorted or have duplicates (at path '{}')", path);
            std::string_view value(in.position(), value_size);
            in.ignore(value_size);
            shared_data_paths->insertData(path.data(), path.size());
            if (default_path_values_serialization)
            {
                ReadBufferFromMemory value_buf(value);
                default_path_values_serialization->deserializeBinary(*shared_data_values, value_buf, getDefaultFormatSettings());
                if (!value_buf.eof())
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The value of path '{}' in a serialized value of JSON column consumed {} bytes, but its size is {}",
                        path, value_buf.count(), value_size);
            }
            else
            {
                assert_cast<ColumnString &>(*shared_data_values).insertData(value.data(), value.size());
            }
        }
    }

    getSharedDataOffsets().push_back(shared_data_paths->size());

    /// Insert default value in all remaining dynamic paths.
    forEachDynamicPath([&](std::string_view, auto & column)
    {
        if (column.size() == current_size)
            column.insertDefault();
    });
}

void ColumnObject::updateHashWithValue(size_t n, SipHash & hash) const
{
    for (auto path : sorted_typed_paths)
        typed_paths.find(path)->second->updateHashWithValue(n, hash);

    /// The hash of the object in row should not depend on the way we store paths (in dynamic paths or in shared data)
    /// and should be the same for the same objects. To support it we update hash with path and its value (if present) in
    /// sorted by path order from both dynamic paths and shared data.
    const auto & shared_data_offsets = getSharedDataOffsets();
    size_t start = shared_data_offsets[static_cast<ssize_t>(n) - 1];
    size_t end = shared_data_offsets[static_cast<ssize_t>(n)];

    /// The number of paths and the size of each path delimit the object, as in `serializeDynamicPathsAndSharedDataIntoArena`.
    size_t num_paths = end - start;
    forEachDynamicPath([&](std::string_view, const auto & column)
    {
        num_paths += !column.isNullAt(n);
    });
    hash.update(num_paths);

    dispatchDefaultPathType([&](auto is_default_path_type)
    {
        const auto & ptrs = getDynamicPathsPtrsForMode<is_default_path_type>();
        auto hash_dynamic_path = [&](std::string_view path_name) ALWAYS_INLINE
        {
            const auto * dynamic_column = ptrs.find(path_name)->second;
            if (!dynamic_column->isNullAt(n))
            {
                hash.update(path_name.size());
                hash.update(path_name);
                if constexpr (is_default_path_type)
                {
                    auto [val_column, val_row] = getDefaultTypeDynamicPathValue(*dynamic_column, n);
                    val_column->updateHashWithValue(val_row, hash);
                }
                else
                {
                    dynamic_column->updateHashWithValue(n, hash);
                }
            }
        };

        auto dynamic_paths_it = sorted_dynamic_paths.begin();
        const auto [shared_data_paths, shared_data_values] = [&]()
        {
            if constexpr (is_default_path_type)
                return getSharedDataPathsAndDefaultTypeValues();
            else
                return getSharedDataPathsAndValues();
        }();

        for (size_t i = start; i != end; ++i)
        {
            auto path = shared_data_paths->getDataAt(i);
            /// Paths in shared data are sorted. Update hash with all paths from dynamic paths that go before this path in sorted order.
            while (dynamic_paths_it != sorted_dynamic_paths.end() && *dynamic_paths_it < path)
            {
                hash_dynamic_path(*dynamic_paths_it);
                ++dynamic_paths_it;
            }

            hash.update(path.size());
            hash.update(path);
            if constexpr (is_default_path_type)
            {
                shared_data_values->updateHashWithValue(i, hash);
            }
            else
            {
                /// Hash the value the same way ColumnDynamic hashes a value in its shared variant, so the hash is layout-independent.
                auto value = shared_data_values->getDataAt(i);
                ReadBufferFromMemory buf(value);
                auto value_type = decodeDataType(buf);

                /// A shared_data entry can be encoded as Nothing (a serialized NULL). Nothing has no usable
                /// default serialization (SerializationNothing::deserializeBinary always throws), so it must be
                /// special-cased here just like SerializationDynamic::deserializeBinary does for ColumnDynamic:
                /// treat it as the null row and hash the same NULL_DISCRIMINATOR that ColumnDynamic::updateHashWithValue
                /// hashes for a null value, instead of hashing a type name and deserialized value.
                if (isNothing(value_type))
                {
                    hash.update(ColumnVariant::NULL_DISCRIMINATOR);
                    continue;
                }

                auto type_name = value_type->getName();
                ColumnDynamic::updateHashWithTypeName(hash, type_name);
                auto tmp_column = value_type->createColumn();
                getDataTypesCache().getSerialization(type_name, value_type)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
                tmp_column->updateHashWithValue(0, hash);
            }
        }

        /// Iterate over all remaining paths in dynamic paths.
        for (; dynamic_paths_it != sorted_dynamic_paths.end(); ++dynamic_paths_it)
            hash_dynamic_path(*dynamic_paths_it);
    });
}

void ColumnObject::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    /// Typed paths are always in the same order for all instances of the same Object type,
    /// so there is no need to hash the paths themselves.
    for (const auto & path : sorted_typed_paths)
        typed_paths.find(path)->second->updateHashWithValueRange(begin, end, hash);

    /// Dynamic paths may differ, so we hash the paths together with values.
    for (const auto & path : sorted_dynamic_paths)
    {
        hash.update(path.size());
        hash.update(path);
        dynamic_paths.find(path)->second->updateHashWithValueRange(begin, end, hash);
    }

    shared_data->updateHashWithValueRange(begin, end, hash);
}

NO_SANITIZE_UNSIGNED_OVERFLOW
void ColumnObject::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// A logically equal object must hash the same regardless of how its paths are split between
    /// dynamic sub-columns and `shared_data` (the split varies across blocks and temp-file round-trips).
    /// Typed paths can never move between sections, so they are chained in a fixed order. Dynamic paths
    /// and `shared_data` can hold the same path, so each `(path, value)` is folded commutatively (`+`)
    /// and a `shared_data` value is decoded to the leaf hash it would have as a typed variant.
    const size_t n = row_end - row_begin;
    PaddedPODArray<UInt32> object_hash(n, WEAK_HASH32_INITIAL_VALUE);

    for (const auto & path : sorted_typed_paths)
        typed_paths.find(path)->second->computeHashInto(row_begin, row_end, object_hash.data(), /*initial=*/false);

    if (global_max_dynamic_paths == 0)
    {
        /// No path can ever be dynamic, so `shared_data` holds every non-typed path in a canonical
        /// layout and its bulk hash is already split-invariant (no per-value decode needed).
        shared_data->computeHashInto(row_begin, row_end, object_hash.data(), /*initial=*/false);
    }
    else
    {
        PaddedPODArray<UInt32> value_hash(n);
        forEachDynamicPath([&](std::string_view path, const auto & column) NO_SANITIZE_UNSIGNED_OVERFLOW
        {
            column.computeHashInto(row_begin, row_end, value_hash.data(), /*initial=*/true);
            const UInt32 path_hash = updateWeakHash32(
                reinterpret_cast<const UInt8 *>(path.data()), path.size(), WEAK_HASH32_INITIAL_VALUE);
            for (size_t i = 0; i < n; ++i)
            {
                /// An absent/NULL path contributes nothing, so `{"a":1}` and `{"a":1,"b":null}` agree.
                if (!column.isNullAt(row_begin + i))
                    object_hash[i] += combineWeakHash32(value_hash[i], path_hash);
            }
        });

        const auto [shared_paths, shared_values] = getSharedDataPathsAndDefaultTypeValues();
        const auto & shared_offsets = getSharedDataOffsets();
        const size_t entries_begin = shared_offsets[static_cast<ssize_t>(row_begin) - 1];
        const size_t num_entries = shared_offsets[static_cast<ssize_t>(row_end) - 1] - entries_begin;
        if (num_entries)
        {
            /// The whole range is hashed in one call so the deserialization can be batched by type.
            PODArray<UInt32> entry_hash(num_entries);
            if (default_path_type)
                shared_values->computeHashInto(entries_begin, entries_begin + num_entries, entry_hash.data(), /*initial=*/true);
            else
                ColumnDynamic::hashSharedValues(assert_cast<const ColumnString &>(*shared_values), entries_begin, num_entries, entry_hash.data());

            for (size_t i = 0; i < n; ++i)
            {
                for (size_t j = shared_offsets[static_cast<ssize_t>(row_begin + i) - 1]; j < shared_offsets[row_begin + i]; ++j)
                {
                    const auto path = shared_paths->getDataAt(j);
                    const UInt32 path_hash = updateWeakHash32(
                        reinterpret_cast<const UInt8 *>(path.data()), path.size(), WEAK_HASH32_INITIAL_VALUE);
                    object_hash[i] += combineWeakHash32(entry_hash[j - entries_begin], path_hash);
                }
            }
        }
    }

    if (initial)
    {
        memcpy(hash_out, object_hash.data(), n * sizeof(UInt32));
    }
    else
    {
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = combineWeakHash32(object_hash[i], hash_out[i]);
    }
}

void ColumnObject::updateHashFast(SipHash & hash) const
{
    for (const auto & [_, column] : typed_paths)
        column->updateHashFast(hash);
    forEachDynamicPath([&](std::string_view, const auto & column) { column.updateHashFast(hash); });
    shared_data->updateHashFast(hash);
}

ColumnPtr ColumnObject::filter(FilterView filt, ssize_t result_size_hint) const
{
    /// The columns below are freshly created here and nobody else references them, so
    /// `IColumn::mutate` on an rvalue only detaches them without copying. Passing them to the
    /// `const ColumnPtr &` overload of `create` instead would leave the local copies alive and
    /// force a deep copy of every path.
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> filtered_typed_paths;
    filtered_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        filtered_typed_paths[path] = IColumn::mutate(column->filter(filt, result_size_hint));

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> filtered_dynamic_paths;
    filtered_dynamic_paths.reserve(dynamic_paths.size());
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        filtered_dynamic_paths[String(path)] = IColumn::mutate(column.filter(filt, result_size_hint));
    });

    auto filtered_shared_data = IColumn::mutate(shared_data->filter(filt, result_size_hint));
    return ColumnObject::create(std::move(filtered_typed_paths), std::move(filtered_dynamic_paths), std::move(filtered_shared_data), max_dynamic_paths, max_dynamic_paths_upper_bound, global_max_dynamic_paths, max_dynamic_types, statistics, default_path_type, dynamic_structure_id);
}

void ColumnObject::filter(FilterView filt)
{
    for (auto & [path, column] : typed_paths)
        column->assumeMutable()->filter(filt);

    forEachDynamicPath([&](std::string_view, auto & column) { column.filter(filt); });

    shared_data->filter(filt);

    statistics.reset();
}

void ColumnObject::expand(FilterView mask, bool inverted)
{
    for (auto & [_, column] : typed_paths)
        column->expand(mask, inverted);
    forEachDynamicPath([&](std::string_view, auto & column) { column.expand(mask, inverted); });
    shared_data->expand(mask, inverted);
}

ColumnPtr ColumnObject::permute(PermutationView perm, size_t limit) const
{
    /// See the comment in `filter`: these columns are exclusively owned here, so `IColumn::mutate`
    /// on an rvalue is free, while the `const ColumnPtr &` overload of `create` would deep copy them.
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> permuted_typed_paths;
    permuted_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        permuted_typed_paths[path] = IColumn::mutate(column->permute(perm, limit));

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> permuted_dynamic_paths;
    permuted_dynamic_paths.reserve(dynamic_paths.size());
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        permuted_dynamic_paths[String(path)] = IColumn::mutate(column.permute(perm, limit));
    });

    auto permuted_shared_data = IColumn::mutate(shared_data->permute(perm, limit));
    return ColumnObject::create(std::move(permuted_typed_paths), std::move(permuted_dynamic_paths), std::move(permuted_shared_data), max_dynamic_paths, max_dynamic_paths_upper_bound, global_max_dynamic_paths, max_dynamic_types, statistics, default_path_type, dynamic_structure_id);
}

ColumnPtr ColumnObject::index(const IColumn & indexes, size_t limit) const
{
    /// See the comment in `filter`: these columns are exclusively owned here, so `IColumn::mutate`
    /// on an rvalue is free, while the `const ColumnPtr &` overload of `create` would deep copy them.
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> indexed_typed_paths;
    indexed_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        indexed_typed_paths[path] = IColumn::mutate(column->index(indexes, limit));

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> indexed_dynamic_paths;
    indexed_dynamic_paths.reserve(dynamic_paths.size());
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        indexed_dynamic_paths[String(path)] = IColumn::mutate(column.index(indexes, limit));
    });

    auto indexed_shared_data = IColumn::mutate(shared_data->index(indexes, limit));
    return ColumnObject::create(std::move(indexed_typed_paths), std::move(indexed_dynamic_paths), std::move(indexed_shared_data), max_dynamic_paths, max_dynamic_paths_upper_bound, global_max_dynamic_paths, max_dynamic_types, statistics, default_path_type, dynamic_structure_id);
}

ColumnPtr ColumnObject::replicate(OffsetsView replicate_offsets) const
{
    /// See the comment in `filter`: these columns are exclusively owned here, so `IColumn::mutate`
    /// on an rvalue is free, while the `const ColumnPtr &` overload of `create` would deep copy them.
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> replicated_typed_paths;
    replicated_typed_paths.reserve(typed_paths.size());
    for (const auto & [path, column] : typed_paths)
        replicated_typed_paths[path] = IColumn::mutate(column->replicate(replicate_offsets));

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> replicated_dynamic_paths;
    replicated_dynamic_paths.reserve(dynamic_paths.size());
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        replicated_dynamic_paths[String(path)] = IColumn::mutate(column.replicate(replicate_offsets));
    });

    auto replicated_shared_data = IColumn::mutate(shared_data->replicate(replicate_offsets));
    return ColumnObject::create(std::move(replicated_typed_paths), std::move(replicated_dynamic_paths), std::move(replicated_shared_data), max_dynamic_paths, max_dynamic_paths_upper_bound, global_max_dynamic_paths, max_dynamic_types, statistics, default_path_type, dynamic_structure_id);
}

VectorWithMemoryTracking<MutableColumnPtr> ColumnObject::scatter(size_t num_columns, SelectorView selector) const
{
    VectorWithMemoryTracking<UnorderedMapWithMemoryTracking<String, MutableColumnPtr>> scattered_typed_paths(num_columns);
    for (auto & typed_paths_ : scattered_typed_paths)
        typed_paths_.reserve(typed_paths.size());

    for (const auto & [path, column] : typed_paths)
    {
        auto scattered_columns = column->scatter(num_columns, selector);
        for (size_t i = 0; i != num_columns; ++i)
            scattered_typed_paths[i][path] = std::move(scattered_columns[i]);
    }

    VectorWithMemoryTracking<UnorderedMapWithMemoryTracking<String, MutableColumnPtr>> scattered_dynamic_paths(num_columns);
    for (auto & dynamic_paths_ : scattered_dynamic_paths)
        dynamic_paths_.reserve(dynamic_paths.size());

    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        auto scattered_columns = column.scatter(num_columns, selector);
        for (size_t i = 0; i != num_columns; ++i)
            scattered_dynamic_paths[i][String(path)] = std::move(scattered_columns[i]);
    });

    auto scattered_shared_data_columns = shared_data->scatter(num_columns, selector);
    VectorWithMemoryTracking<MutableColumnPtr> result_columns;
    result_columns.reserve(num_columns);
    for (size_t i = 0; i != num_columns; ++i)
        result_columns.emplace_back(ColumnObject::create(std::move(scattered_typed_paths[i]), std::move(scattered_dynamic_paths[i]), std::move(scattered_shared_data_columns[i]), max_dynamic_paths, max_dynamic_paths_upper_bound, global_max_dynamic_paths, max_dynamic_types, statistics, default_path_type, dynamic_structure_id));
    return result_columns;
}

struct ColumnObject::ComparatorBase
{
    const ColumnObject & parent;
    int nan_direction_hint;

    ComparatorBase(const ColumnObject & parent_, int nan_direction_hint_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = parent.compareAt(lhs, rhs, parent, nan_direction_hint);

        return res;
    }
};

void ColumnObject::getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                  size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorAscendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorAscendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorDescendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorDescendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
}

void ColumnObject::updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                     size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorEqual(*this, nan_direction_hint);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
}

void ColumnObject::reserve(size_t n)
{
    for (auto & [_, column] : typed_paths)
        column->reserve(n);
    forEachDynamicPath([&](std::string_view, auto & column) { column.reserve(n); });
    shared_data->reserve(n);
}

size_t ColumnObject::capacity() const
{
    return shared_data->capacity();
}

void ColumnObject::shrinkToFit()
{
    for (auto & [_, column] : typed_paths)
        column->shrinkToFit();
    forEachDynamicPath([](std::string_view, auto & column) { column.shrinkToFit(); });
    shared_data->shrinkToFit();
}

void ColumnObject::ensureOwnership()
{
    for (auto & [_, column] : typed_paths)
        column->ensureOwnership();
    forEachDynamicPath([](std::string_view, auto & column) { column.ensureOwnership(); });
    shared_data->ensureOwnership();
}

size_t ColumnObject::byteSize() const
{
    size_t size = 0;
    for (const auto & [_, column] : typed_paths)
        size += column->byteSize();
    forEachDynamicPath([&](std::string_view, const auto & column) { size += column.byteSize(); });
    size += shared_data->byteSize();
    return size;
}

size_t ColumnObject::byteSizeAt(size_t n) const
{
    size_t size = 0;
    for (const auto & [_, column] : typed_paths)
        size += column->byteSizeAt(n);
    forEachDynamicPath([&](std::string_view, const auto & column) { size += column.byteSizeAt(n); });
    size += shared_data->byteSizeAt(n);
    return size;
}

size_t ColumnObject::allocatedBytes() const
{
    size_t size = 0;
    for (const auto & [_, column] : typed_paths)
        size += column->allocatedBytes();
    forEachDynamicPath([&](std::string_view, const auto & column) { size += column.allocatedBytes(); });
    size += shared_data->allocatedBytes();
    return size;
}

void ColumnObject::protect()
{
    for (auto & [_, column] : typed_paths)
        column->protect();
    forEachDynamicPath([](std::string_view, auto & column) { column.protect(); });
    shared_data->protect();
}

void ColumnObject::forEachMutableSubcolumn(DB::IColumn::MutableColumnCallback callback)
{
    /// The callback may replace a typed path column (e.g. `IColumn::mutate` clones a shared child).
    /// Refresh its cached pointer right after each replacement, so the cache stays consistent with
    /// `typed_paths` even if the callback throws for one of the subsequent paths.
    chassert(sorted_typed_path_columns.size() == sorted_typed_paths.size());
    for (size_t i = 0; i < sorted_typed_paths.size(); ++i)
    {
        auto & column = typed_paths.find(sorted_typed_paths[i])->second;
        callback(column);
        sorted_typed_path_columns[i] = column.get();
    }
    size_t dynamic_path_index = 0;
    for (const auto & path : sorted_dynamic_paths)
    {
        auto it = dynamic_paths.find(path);
        callback(it->second);
        if (default_path_type)
        {
            auto * column = assert_cast<ColumnVariant *>(it->second.get());
            default_type_dynamic_paths_ptrs[it->first] = column;
            if (dynamic_structure_id)
                sorted_default_type_dynamic_path_columns[dynamic_path_index].second = column;
        }
        else
        {
            auto * column = assert_cast<ColumnDynamic *>(it->second.get());
            dynamic_paths_ptrs[it->first] = column;
            if (dynamic_structure_id)
                sorted_dynamic_path_columns[dynamic_path_index].second = column;
        }
        ++dynamic_path_index;
    }
    callback(shared_data);
}

void ColumnObject::forEachMutableSubcolumnRecursively(DB::IColumn::RecursiveMutableColumnCallback callback)
{
    for (const auto & path : sorted_typed_paths)
    {
        auto & column = typed_paths.find(path)->second;
        callback(*column);
        column->forEachMutableSubcolumnRecursively(callback);
    }

    rebuildSortedTypedPathColumns();

    size_t dynamic_path_index = 0;
    for (const auto & path : sorted_dynamic_paths)
    {
        auto it = dynamic_paths.find(path);
        callback(*it->second);
        it->second->forEachMutableSubcolumnRecursively(callback);
        if (default_path_type)
        {
            auto * column = assert_cast<ColumnVariant *>(it->second.get());
            default_type_dynamic_paths_ptrs[it->first] = column;
            if (dynamic_structure_id)
                sorted_default_type_dynamic_path_columns[dynamic_path_index].second = column;
        }
        else
        {
            auto * column = assert_cast<ColumnDynamic *>(it->second.get());
            dynamic_paths_ptrs[it->first] = column;
            if (dynamic_structure_id)
                sorted_dynamic_path_columns[dynamic_path_index].second = column;
        }
        ++dynamic_path_index;
    }
    callback(*shared_data);
    shared_data->forEachMutableSubcolumnRecursively(callback);
}

void ColumnObject::forEachSubcolumn(DB::IColumn::ColumnCallback callback) const
{
    for (const auto & path : sorted_typed_paths)
        callback(typed_paths.find(path)->second);
    for (const auto & path : sorted_dynamic_paths)
        callback(dynamic_paths.find(path)->second);

    callback(shared_data);
}

void ColumnObject::forEachSubcolumnRecursively(DB::IColumn::RecursiveColumnCallback callback) const
{
    for (const auto & path : sorted_typed_paths)
    {
        const auto & column = typed_paths.find(path)->second;
        callback(*column);
        column->forEachSubcolumnRecursively(callback);
    }
    for (const auto & path : sorted_dynamic_paths)
    {
        const auto & column = dynamic_paths.find(path)->second;
        callback(*column);
        column->forEachSubcolumnRecursively(callback);
    }
    callback(*shared_data);
    shared_data->forEachSubcolumnRecursively(callback);
}

bool ColumnObject::structureEquals(const IColumn & rhs) const
{
    /// 2 Object columns have equal structure if they have the same typed paths and global_max_dynamic_paths/max_dynamic_types.
    const auto * rhs_object = typeid_cast<const ColumnObject *>(&rhs);
    if (!rhs_object || typed_paths.size() != rhs_object->typed_paths.size() || global_max_dynamic_paths != rhs_object->global_max_dynamic_paths || max_dynamic_types != rhs_object->max_dynamic_types
        || !defaultPathTypesEqual(default_path_type, rhs_object->default_path_type))
        return false;

    for (const auto & [path, column] : typed_paths)
    {
        auto it = rhs_object->typed_paths.find(path);
        if (it == rhs_object->typed_paths.end() || !it->second->structureEquals(*column))
            return false;
    }

    return true;
}

ColumnPtr ColumnObject::compress(bool force_compression) const
{
    UnorderedMapWithMemoryTracking<String, ColumnPtr> compressed_typed_paths;
    compressed_typed_paths.reserve(typed_paths.size());
    size_t byte_size = 0;
    for (const auto & [path, column] : typed_paths)
    {
        auto compressed_column = column->compress(force_compression);
        byte_size += compressed_column->byteSize();
        compressed_typed_paths[path] = std::move(compressed_column);
    }

    UnorderedMapWithMemoryTracking<String, ColumnPtr> compressed_dynamic_paths;
    compressed_dynamic_paths.reserve(dynamic_paths.size());
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        auto compressed_column = column.compress(force_compression);
        byte_size += compressed_column->byteSize();
        compressed_dynamic_paths[String(path)] = std::move(compressed_column);
    });

    auto compressed_shared_data = shared_data->compress(force_compression);
    byte_size += compressed_shared_data->byteSize();

    auto decompress =
        [my_compressed_typed_paths = std::move(compressed_typed_paths),
         my_compressed_dynamic_paths = std::move(compressed_dynamic_paths),
         my_compressed_shared_data = std::move(compressed_shared_data),
         my_max_dynamic_paths = max_dynamic_paths,
         my_max_dynamic_paths_upper_bound = max_dynamic_paths_upper_bound,
         my_global_max_dynamic_paths = global_max_dynamic_paths,
         my_max_dynamic_types = max_dynamic_types,
         my_statistics = statistics,
         my_default_path_type = default_path_type,
         my_dynamic_structure_id = dynamic_structure_id]() mutable
    {
        /// See the comment in `filter`: a column that was really compressed is decompressed into a
        /// fresh, exclusively owned column, so `IColumn::mutate` on the rvalue is free, while the
        /// `const ColumnPtr &` overload of `create` would deep copy it.
        ///
        /// A path whose compression was a no-op is different: `decompress` returns the very child
        /// that is also captured here, and the captured owners cannot be released because this
        /// callback runs once per read. `IColumn::mutate` then deep copies that child. This copy is
        /// accepted on purpose: `ColumnObject` keeps raw mutable pointers to its paths, so it cannot
        /// borrow a shared child the way `ColumnArray`, `ColumnTuple` and `ColumnMap` do, and
        /// aliasing it via `assumeMutable` is exactly the pattern the ownership checks in
        /// `IColumn::mutate` exist to catch. Keeping this path zero-copy would need `ColumnObject`
        /// to store shared immutable children.
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> decompressed_typed_paths;
        decompressed_typed_paths.reserve(my_compressed_typed_paths.size());
        for (const auto & [path, column] : my_compressed_typed_paths)
            decompressed_typed_paths[path] = IColumn::mutate(column->decompress());

        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> decompressed_dynamic_paths;
        decompressed_dynamic_paths.reserve(my_compressed_dynamic_paths.size());
        for (const auto & [path, column] : my_compressed_dynamic_paths)
            decompressed_dynamic_paths[path] = IColumn::mutate(column->decompress());

        auto decompressed_shared_data = IColumn::mutate(my_compressed_shared_data->decompress());
        return ColumnPtr(ColumnObject::create(std::move(decompressed_typed_paths), std::move(decompressed_dynamic_paths), std::move(decompressed_shared_data), my_max_dynamic_paths, my_max_dynamic_paths_upper_bound, my_global_max_dynamic_paths, my_max_dynamic_types, my_statistics, my_default_path_type, my_dynamic_structure_id));
    };

    return ColumnCompressed::create(size(), byte_size, decompress);
}

void ColumnObject::finalize()
{
    for (auto & [_, column] : typed_paths)
        column->finalize();
    forEachDynamicPath([](std::string_view, auto & column) { column.finalize(); });
    shared_data->finalize();
}

bool ColumnObject::isFinalized() const
{
    bool finalized = true;
    for (const auto & [_, column] : typed_paths)
        finalized &= column->isFinalized();
    forEachDynamicPath([&](std::string_view, const auto & column) { finalized &= column.isFinalized(); });
    finalized &= shared_data->isFinalized();
    return finalized;
}

void ColumnObject::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    min = Object();
    max = Object();

    if (start >= end)
        return;

    size_t min_idx = start;
    size_t max_idx = start;

    for (size_t i = start + 1; i < end; ++i)
    {
        if (compareAt(i, min_idx, *this, /* nan_direction_hint = */ 1) < 0)
            min_idx = i;
        else if (compareAt(i, max_idx, *this, /* nan_direction_hint = */ -1) > 0)
            max_idx = i;
    }

    get(min_idx, min);
    get(max_idx, max);
}

namespace
{

const ColumnObject & getSourceObjectColumn(const IColumn & source, const ColumnObject & column, std::string_view operation)
{
    const auto * source_object = typeid_cast<const ColumnObject *>(&source);
    if (!source_object)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for {} of {} is not Object, but {}", operation, column.getName(), source.getName());
    return *source_object;
}

/// The limit of the shared data paths statistics built from `source_columns`: the largest limit of the sources that
/// have statistics, or the default if none has.
size_t getMaxSharedDataPathsOfSources(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const ColumnObject & column, std::string_view operation)
{
    std::optional<size_t> max_shared_data_paths;
    for (const auto & source_column : source_columns)
    {
        if (const auto & source_statistics = getSourceObjectColumn(*source_column, column, operation).getStatistics())
            max_shared_data_paths = std::max(max_shared_data_paths.value_or(0), source_statistics->max_shared_data_paths);
    }
    return max_shared_data_paths.value_or(ColumnObject::Statistics::DEFAULT_MAX_SHARED_DATA_PATHS);
}

}

void ColumnObject::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    if (source_columns.empty())
        return;

    /// Dynamic paths of source Object columns may differ.
    /// We want to preallocate memory for all dynamic paths we will have after squashing.
    /// It may happen that the total number of dynamic paths in source columns will
    /// exceed the limit, in this case we will choose the most frequent paths.
    UnorderedMapWithMemoryTracking<String, size_t> path_to_total_number_of_non_null_values;

    auto add_dynamic_paths = [&](const ColumnObject & source_object)
    {
        source_object.forEachDynamicPath([&](std::string_view path, const auto & dynamic_column)
        {
            auto it = path_to_total_number_of_non_null_values.find(String(path));
            if (it == path_to_total_number_of_non_null_values.end())
                it = path_to_total_number_of_non_null_values.emplace(path, 0).first;
            it->second += (dynamic_column.size() - dynamic_column.getNumberOfDefaultRows());
        });
    };

    /// The later loop over `source_columns` relies on this check.
    for (const auto & source_column : source_columns)
        add_dynamic_paths(getSourceObjectColumn(*source_column, *this, "squashing"));

    /// Add dynamic paths from this object column.
    add_dynamic_paths(*this);

    /// It might happen that current max_dynamic_paths is less then its upper bound
    /// but the shared data is empty. For example if this block was deserialized from Native format.
    /// In this case we should set max_dynamic_paths to the upper bound, so during squashing we
    /// will insert new types to SharedVariant only when that limit is reached.
    /// Raising the limit is only safe while nothing has been spilled yet: otherwise a path could be
    /// promoted to a dynamic path while the earlier rows still keep it in shared data.
    if (getSharedDataPaths().empty() && max_dynamic_paths != max_dynamic_paths_upper_bound)
    {
        /// The squashed sources can add new dynamic paths.
        unfixDynamicStructure();
        max_dynamic_paths = max_dynamic_paths_upper_bound;
    }

    /// Check if the number of all dynamic paths exceeds the limit.
    if (path_to_total_number_of_non_null_values.size() > max_dynamic_paths)
    {
        /// We want to keep the most frequent paths in the resulting object column.
        /// Sort paths by total number of non null values.
        /// Don't include paths from current column as we cannot change them.
        VectorWithMemoryTracking<std::pair<size_t, std::string_view>> paths_with_sizes;
        paths_with_sizes.reserve(path_to_total_number_of_non_null_values.size() - dynamic_paths.size());
        for (const auto & [path, size] : path_to_total_number_of_non_null_values)
        {
            if (!dynamic_paths.contains(path))
                paths_with_sizes.emplace_back(size, path);
        }

        /// If sizes are equal, sort by path names in ascending order (for easier testing purposes).
        const auto compare_paths = [](const auto & left, const auto & right)
        {
            return std::tie(left.first, right.second) < std::tie(right.first, left.second);
        };

        /// Fill dynamic_paths with first paths in sorted list until we reach the limit.
        size_t paths_to_add = max_dynamic_paths - dynamic_paths.size();
        sortAndKeepTop(paths_with_sizes, paths_to_add, compare_paths);
        for (const auto & [_, path] : paths_with_sizes)
            addNewDynamicPath(path);
    }
    /// Otherwise keep all paths.
    else
    {
        /// Create columns for new dynamic paths.
        for (const auto & [path, _] : path_to_total_number_of_non_null_values)
        {
            if (!dynamic_paths.contains(path))
                addNewDynamicPath(path);
        }
    }

    /// Now current object column has all resulting dynamic paths and we can call
    /// prepareForSquashing on them to preallocate the memory.
    /// Also we can preallocate memory for dynamic paths and shared data.
    VectorWithMemoryTracking<ColumnPtr> shared_data_source_columns;
    shared_data_source_columns.reserve(source_columns.size());
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<ColumnPtr>> typed_paths_source_columns;
    typed_paths_source_columns.reserve(typed_paths.size());
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<ColumnPtr>> dynamic_paths_source_columns;
    dynamic_paths_source_columns.reserve(dynamic_paths.size());

    for (const auto & [path, column] : typed_paths)
        typed_paths_source_columns[path].reserve(source_columns.size());

    for (const auto & [path, column] : dynamic_paths)
        dynamic_paths_source_columns[path].reserve(source_columns.size());

    /// Include the rows that this column already has: the discriminators and offsets of the dynamic paths are reserved
    /// exactly, so a smaller reservation makes every dynamic path grow (reallocate and copy) during the squashing.
    size_t total_size = size();
    for (const auto & source_column : source_columns)
    {
        const auto & source_object_column = assert_cast<const ColumnObject &>(*source_column);
        total_size += source_object_column.size();
        shared_data_source_columns.push_back(source_object_column.shared_data);

        for (const auto & [path, column] : source_object_column.typed_paths)
            typed_paths_source_columns.at(path).push_back(column);

        for (const auto & [path, column] : source_object_column.dynamic_paths)
        {
            if (dynamic_paths.contains(path))
                dynamic_paths_source_columns.at(path).push_back(column);
        }
    }

    shared_data->prepareForSquashing(shared_data_source_columns, factor);

    for (const auto & [path, source_typed_columns] : typed_paths_source_columns)
        typed_paths[path]->prepareForSquashing(source_typed_columns, factor);

    for (const auto & [path, source_dynamic_columns] : dynamic_paths_source_columns)
    {
        if (default_path_type)
        {
            dynamic_paths[path]->reserve(total_size * factor);
            dynamic_paths[path]->prepareForSquashing(source_dynamic_columns, factor);
        }
        else
        {
            /// ColumnDynamic::prepareForSquashing may not preallocate enough memory for discriminators and offsets
            /// because source columns may not have this dynamic path (and so dynamic columns filled with nulls).
            /// For this reason we first call ColumnDynamic::reserve with resulting size to preallocate memory for
            /// discriminators and offsets and ColumnDynamic::prepareVariantsForSquashing to preallocate memory
            /// for all variants inside Dynamic.
            dynamic_paths_ptrs[path]->reserve(total_size * factor);
            dynamic_paths_ptrs[path]->prepareVariantsForSquashing(source_dynamic_columns, factor);
        }
    }
}

bool ColumnObject::dynamicStructureEquals(const IColumn & rhs) const
{
    const auto * rhs_object = typeid_cast<const ColumnObject *>(&rhs);
    if (!rhs_object || typed_paths.size() != rhs_object->typed_paths.size()
        || global_max_dynamic_paths != rhs_object->global_max_dynamic_paths || max_dynamic_types != rhs_object->max_dynamic_types
        || dynamic_paths.size() != rhs_object->dynamic_paths.size() || !defaultPathTypesEqual(default_path_type, rhs_object->default_path_type))
        return false;

    for (const auto & [path, column] : typed_paths)
    {
        auto it = rhs_object->typed_paths.find(path);
        if (it == rhs_object->typed_paths.end() || !it->second->dynamicStructureEquals(*column))
            return false;
    }

    for (const auto & [path, column] : dynamic_paths)
    {
        auto it = rhs_object->dynamic_paths.find(path);
        if (it == rhs_object->dynamic_paths.end() || !it->second->dynamicStructureEquals(*column))
            return false;
    }

    return true;
}

void ColumnObject::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "chooseDynamicStructureForMerge should be called only on empty Object column");

    /// During serialization of Object column in MergeTree all Object columns
    /// in single part must have the same structure (the same dynamic paths). During merge
    /// resulting column is constructed by inserting from source columns,
    /// but it may happen that resulting column doesn't have rows from all source parts
    /// but only from subset of them, and as a result some dynamic paths could be missing
    /// and structures of resulting column may differ.
    /// To solve this problem, before merge we create empty resulting column and use this method
    /// to take dynamic structure from all source columns even if we won't insert
    /// rows from some of them.

    /// We want to construct resulting set of dynamic paths with paths that have least number of null values in source columns
    /// and insert the rest paths into shared data if we exceed the limit of dynamic paths.
    /// First, collect all dynamic paths from all source columns and calculate total number of non-null values.
    /// We read source statistics to make path selection decisions, but do not update statistics in the result.
    /// The later loops over `source_columns` rely on the check of the sources in it.
    size_t max_shared_data_paths = getMaxSharedDataPathsOfSources(source_columns, *this, "merge");
    UnorderedMapWithMemoryTracking<String, size_t> path_to_total_number_of_non_null_values;
    for (const auto & source_column : source_columns)
    {
        const auto & source_object = assert_cast<const ColumnObject &>(*source_column);
        /// During deserialization from MergeTree we will have statistics from the whole
        /// data part with number of non null values for each dynamic path.
        const auto & source_statistics = source_object.getOrCalculateStatistics(max_shared_data_paths);
        source_object.forEachDynamicPath([&](std::string_view path, const auto & column)
        {
            auto it = path_to_total_number_of_non_null_values.find(String(path));
            if (it == path_to_total_number_of_non_null_values.end())
                it = path_to_total_number_of_non_null_values.emplace(path, 0).first;
            size_t size = column.size() - column.getNumberOfDefaultRows();
            auto statistics_it = source_statistics->dynamic_paths_statistics.find(String(path));
            if (statistics_it != source_statistics->dynamic_paths_statistics.end())
                size = statistics_it->second;
            it->second += size;
        });

        /// Add paths from shared data statistics. It can help extracting frequent paths
        /// from shared data to dynamic paths.
        for (const auto & [path, size] : source_statistics->shared_data_paths_statistics)
        {
            auto it = path_to_total_number_of_non_null_values.find(path);
            if (it == path_to_total_number_of_non_null_values.end())
                it = path_to_total_number_of_non_null_values.emplace(path, 0).first;
            it->second += size;
        }
    }

    /// Reset current state.
    unfixDynamicStructure();
    dynamic_paths.clear();
    dynamic_paths_ptrs.clear();
    default_type_dynamic_paths_ptrs.clear();
    sorted_dynamic_paths.clear();
    /// If max_dynamic_subcolumns is set, use it as max number of paths.
    max_dynamic_paths
        = max_dynamic_subcolumns ? std::min(*max_dynamic_subcolumns, max_dynamic_paths_upper_bound) : max_dynamic_paths_upper_bound;

    /// Check if the number of all dynamic paths exceeds the limit.
    if (path_to_total_number_of_non_null_values.size() > max_dynamic_paths)
    {
        /// Sort paths by total number of non null values.
        VectorWithMemoryTracking<std::pair<size_t, std::string_view>> paths_with_sizes;
        paths_with_sizes.reserve(path_to_total_number_of_non_null_values.size());
        for (const auto & [path, size] : path_to_total_number_of_non_null_values)
            paths_with_sizes.emplace_back(size, path);

        /// If sizes are equal, sort by path names in ascending order (for easier testing purposes).
        const auto compare_paths = [](const auto & left, const auto & right)
        {
            return std::tuple(right.first, left.second) < std::tuple(left.first, right.second);
        };
        sortAndKeepTop(paths_with_sizes, max_dynamic_paths, compare_paths);

        /// Fill dynamic_paths with first max_dynamic_paths paths in sorted list.
        for (const auto & [_, path] : paths_with_sizes)
        {
            auto it = dynamic_paths.emplace(path, createDynamicPathColumn()).first;
            if (default_path_type)
                default_type_dynamic_paths_ptrs.emplace(path, assert_cast<ColumnVariant *>(it->second.get()));
            else
                dynamic_paths_ptrs.emplace(path, assert_cast<ColumnDynamic *>(it->second.get()));
            sorted_dynamic_paths.insert(it->first);
        }
    }
    /// Use all dynamic paths from all source columns.
    else
    {
        for (const auto & [path, _] : path_to_total_number_of_non_null_values)
        {
            auto it = dynamic_paths.emplace(path, createDynamicPathColumn()).first;
            if (default_path_type)
                default_type_dynamic_paths_ptrs[path] = assert_cast<ColumnVariant *>(it->second.get());
            else
                dynamic_paths_ptrs[path] = assert_cast<ColumnDynamic *>(it->second.get());
            sorted_dynamic_paths.insert(it->first);
        }
    }

    /// Fix the selected dynamic paths.
    /// It's needed to avoid adding new unexpected dynamic paths during inserts into this column during merge.
    fixDynamicStructure();

    /// Now we have the resulting set of dynamic paths that will be used in all merged columns.
    /// As we use Dynamic column for dynamic paths, we should call `chooseDynamicStructureForMerge`
    /// on all resulting dynamic columns.
    for (auto & [path, column] : dynamic_paths)
    {
        VectorWithMemoryTracking<ColumnPtr> dynamic_path_source_columns;
        for (const auto & source_column : source_columns)
        {
            const auto & source_object = assert_cast<const ColumnObject &>(*source_column);
            auto it = source_object.dynamic_paths.find(path);
            if (it != source_object.dynamic_paths.end())
                dynamic_path_source_columns.push_back(it->second);
        }
        column->chooseDynamicStructureForMerge(dynamic_path_source_columns, max_dynamic_subcolumns);
    }

    /// Typed paths also can contain types with dynamic structure.
    for (auto & [path, column] : typed_paths)
    {
        VectorWithMemoryTracking<ColumnPtr> typed_path_source_columns;
        typed_path_source_columns.reserve(source_columns.size());
        for (const auto & source_column : source_columns)
            typed_path_source_columns.push_back(assert_cast<const ColumnObject &>(*source_column).typed_paths.at(path));
        column->chooseDynamicStructureForMerge(typed_path_source_columns, max_dynamic_subcolumns);
    }
}

void ColumnObject::takeExactDynamicStructureFrom(const IColumn & source)
{
    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "takeExactDynamicStructureFrom should be called only on empty Object column");

    const auto & source_object = getSourceObjectColumn(source, *this, "dynamic structure");

    for (auto & [path, column] : typed_paths)
        column->takeExactDynamicStructureFrom(*source_object.typed_paths.at(path));

    unfixDynamicStructure();
    dynamic_paths.clear();
    dynamic_paths_ptrs.clear();
    default_type_dynamic_paths_ptrs.clear();
    sorted_dynamic_paths.clear();
    for (const auto & [path, column] : source_object.getDynamicPaths())
    {
        auto it = dynamic_paths.emplace(path, createDynamicPathColumn()).first;
        it->second->takeExactDynamicStructureFrom(*column);
        if (default_path_type)
            default_type_dynamic_paths_ptrs.emplace(path, assert_cast<ColumnVariant *>(it->second.get()));
        else
            dynamic_paths_ptrs.emplace(path, assert_cast<ColumnDynamic *>(it->second.get()));
        sorted_dynamic_paths.insert(it->first);
    }

    /// Fix the dynamic paths.
    /// It's needed to avoid adding new unexpected dynamic paths during later inserts into this column.
    /// max_dynamic_paths_upper_bound is deliberately left alone: lowering it to the same value would
    /// make `prepareForSquashing` restore max_dynamic_paths to it and so undo this freeze.
    fixDynamicStructure();
}

void ColumnObject::fixDynamicStructure()
{
    /// The paths have a dynamic structure of their own (for example, the variants of a Dynamic path), so fix it as well.
    for (auto & [_, column] : typed_paths)
        column->fixDynamicStructure();
    for (auto & [_, column] : dynamic_paths)
        column->fixDynamicStructure();

    if (dynamic_structure_id)
        return;

    /// Set max_dynamic_paths to the number of dynamic paths.
    /// It's needed to avoid adding new unexpected dynamic paths during later inserts into this column.
    max_dynamic_paths = dynamic_paths.size();
    dynamic_structure_id = generateDynamicStructureId();
    rebuildSortedDynamicPathColumns();
}

ColumnObject::StatisticsPtr ColumnObject::getOrCalculateStatistics(std::optional<size_t> max_shared_data_paths) const
{
    if (statistics)
        return statistics;

    auto calculated_statistics = std::make_shared<Statistics>();
    forEachDynamicPath([&](std::string_view path, const auto & column)
    {
        calculated_statistics->dynamic_paths_statistics[String(path)] = column.size() - column.getNumberOfDefaultRows();
    });

    calculated_statistics->max_shared_data_paths = max_shared_data_paths.value_or(Statistics::DEFAULT_MAX_SHARED_DATA_PATHS);
    ObjectSharedDataPathsCounter counter(calculated_statistics->max_shared_data_paths);
    const auto & shared_data_paths = getSharedDataPaths();
    for (size_t i = 0; i != shared_data_paths.size(); ++i)
        counter.add(shared_data_paths.getDataAt(i));
    calculated_statistics->shared_data_paths_statistics = std::move(counter).getMostFrequentPaths();

    return calculated_statistics;
}

bool ColumnObject::hasSharedDataPathsStatistics() const
{
    if (statistics)
        return !statistics->shared_data_paths_statistics.empty();
    return !getSharedDataNestedColumn().getData().empty();
}

void ColumnObject::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings)
{
    /// Assumes dynamic structure has already been set by `takeExactDynamicStructureFrom` or `chooseDynamicStructureForMerge`.

    /// The loops over `source_columns` below rely on the check of the sources in it, so it is called even when the
    /// limit is passed, which takes priority over the limits of the sources.
    size_t max_shared_data_paths = getMaxSharedDataPathsOfSources(source_columns, *this, "statistics");
    if (settings.object_shared_data_max_paths)
        max_shared_data_paths = *settings.object_shared_data_max_paths;

    /// The writer of a part takes the statistics from its sample column for every block. When the statistics of the
    /// only source already match our dynamic paths, the code below would build an exact copy of them, so share them.
    if (source_columns.size() == 1)
    {
        const auto & source_object = assert_cast<const ColumnObject &>(*source_columns.front());
        auto source_statistics = source_object.getOrCalculateStatistics(max_shared_data_paths);
        bool can_share = source_statistics->shared_data_paths_statistics.size() <= max_shared_data_paths;
        for (const auto & [path, _] : source_statistics->dynamic_paths_statistics)
            can_share = can_share && dynamic_paths.contains(path);
        for (const auto & [path, _] : dynamic_paths)
            can_share = can_share && !source_statistics->shared_data_paths_statistics.contains(path);

        if (can_share)
        {
            statistics = std::move(source_statistics);
            for (auto & [path, column] : dynamic_paths)
            {
                auto it = source_object.dynamic_paths.find(path);
                if (it != source_object.dynamic_paths.end())
                    column->takeOrCalculateStatisticsFrom({it->second}, settings);
            }
            for (auto & [path, column] : typed_paths)
                column->takeOrCalculateStatisticsFrom({source_object.typed_paths.at(path)}, settings);
            return;
        }
    }

    Statistics new_statistics;
    new_statistics.max_shared_data_paths = max_shared_data_paths;
    /// Collect total sizes for paths that are not in our dynamic_paths (candidates for shared data statistics).
    Statistics::SharedDataPathsStatistics shared_data_candidates;
    for (const auto & source_column : source_columns)
    {
        const auto & source_object = assert_cast<const ColumnObject &>(*source_column);
        const auto & source_statistics = source_object.getOrCalculateStatistics(max_shared_data_paths);

        /// For dynamic paths in source statistics: if the path is in our dynamic structure, add directly;
        /// otherwise accumulate in shared data candidates.
        for (const auto & [path, size] : source_statistics->dynamic_paths_statistics)
        {
            if (dynamic_paths.contains(path))
                new_statistics.dynamic_paths_statistics[path] += size;
            else
                shared_data_candidates[path] += size;
        }

        /// For shared data paths in source statistics: if the path got promoted to a dynamic path
        /// in the merged structure, add to dynamic_paths_statistics; otherwise accumulate in shared data candidates.
        for (const auto & [path, size] : source_statistics->shared_data_paths_statistics)
        {
            if (dynamic_paths.contains(path))
                new_statistics.dynamic_paths_statistics[path] += size;
            else
                shared_data_candidates[path] += size;
        }
    }

    keepMostFrequentSharedDataPaths(shared_data_candidates, max_shared_data_paths);
    new_statistics.shared_data_paths_statistics = std::move(shared_data_candidates);

    statistics = std::make_shared<const Statistics>(std::move(new_statistics));

    /// Recursively update statistics for nested dynamic paths.
    for (auto & [path, column] : dynamic_paths)
    {
        VectorWithMemoryTracking<ColumnPtr> dynamic_path_source_columns;
        for (const auto & source_column : source_columns)
        {
            const auto & source_object = assert_cast<const ColumnObject &>(*source_column);
            auto it = source_object.dynamic_paths.find(path);
            if (it != source_object.dynamic_paths.end())
                dynamic_path_source_columns.push_back(it->second);
        }
        if (!dynamic_path_source_columns.empty())
            column->takeOrCalculateStatisticsFrom(dynamic_path_source_columns, settings);
    }

    /// Recursively update statistics for typed paths.
    for (auto & [path, column] : typed_paths)
    {
        VectorWithMemoryTracking<ColumnPtr> typed_path_source_columns;
        typed_path_source_columns.reserve(source_columns.size());
        for (const auto & source_column : source_columns)
            typed_path_source_columns.push_back(assert_cast<const ColumnObject &>(*source_column).typed_paths.at(path));
        column->takeOrCalculateStatisticsFrom(typed_path_source_columns, settings);
    }
}

size_t ColumnObject::findPathLowerBoundInSharedData(std::string_view path, const ColumnString & shared_data_paths, size_t start, size_t end)
{
    /// Simple random access iterator over values in ColumnString in specified range.
    class Iterator
    {
    public:
        using difference_type = size_t;
        using value_type = std::string_view;
        using iterator_category = std::random_access_iterator_tag;
        using pointer = std::string_view*;
        using reference = std::string_view&;

        Iterator() = delete;
        Iterator(const ColumnString * data_, size_t index_) : data(data_), index(index_) {}
        Iterator(const Iterator & rhs) = default;
        Iterator & operator=(const Iterator & rhs) = default;
        inline Iterator& operator+=(difference_type rhs) { index += rhs; return *this;}
        inline std::string_view operator*() const {return data->getDataAt(index);}

        inline Iterator& operator++() { ++index; return *this; }
        inline difference_type operator-(const Iterator & rhs) const {return index - rhs.index; }

        const ColumnString * data;
        size_t index;
    };

    Iterator start_it(&shared_data_paths, start);
    Iterator end_it(&shared_data_paths, end);
    auto it = std::lower_bound(start_it, end_it, path);
    return it.index;
}

void ColumnObject::fillPathColumnFromSharedData(
    IColumn & path_column, std::string_view path, const ColumnPtr & shared_data_column, size_t start, size_t end)
{
    const auto & shared_data_array = assert_cast<const ColumnArray &>(*shared_data_column);
    const auto & shared_data_offsets = shared_data_array.getOffsets();
    size_t first_offset = shared_data_offsets[static_cast<ssize_t>(start) - 1];
    size_t last_offset = shared_data_offsets[static_cast<ssize_t>(end) - 1];
    /// Check if we have at least one row with data.
    if (first_offset == last_offset)
    {
        path_column.insertManyDefaults(end - start);
        return;
    }

    const auto & shared_data_tuple = assert_cast<const ColumnTuple &>(shared_data_array.getData());
    const auto & shared_data_paths = assert_cast<const ColumnString &>(shared_data_tuple.getColumn(0));
    if (auto * variant_column = typeid_cast<ColumnVariant *>(&path_column))
    {
        const auto & shared_data_values = shared_data_tuple.getColumn(1);
        for (size_t i = start; i != end; ++i)
        {
            size_t paths_start = shared_data_offsets[static_cast<ssize_t>(i) - 1];
            size_t paths_end = shared_data_offsets[static_cast<ssize_t>(i)];
            auto lower_bound_path_index = ColumnObject::findPathLowerBoundInSharedData(path, shared_data_paths, paths_start, paths_end);
            if (lower_bound_path_index != paths_end && shared_data_paths.getDataAt(lower_bound_path_index) == path)
                insertDefaultTypeDynamicPathValueFrom(*variant_column, shared_data_values, lower_bound_path_index);
            else
                variant_column->insertDefault();
        }
        return;
    }

    const auto & shared_data_values = assert_cast<const ColumnString &>(shared_data_tuple.getColumn(1));
    const auto & dynamic_serialization = getDynamicSerialization();
    for (size_t i = start; i != end; ++i)
    {
        size_t paths_start = shared_data_offsets[static_cast<ssize_t>(i) - 1];
        size_t paths_end = shared_data_offsets[static_cast<ssize_t>(i)];
        auto lower_bound_path_index = ColumnObject::findPathLowerBoundInSharedData(path, shared_data_paths, paths_start, paths_end);
        if (lower_bound_path_index != paths_end && shared_data_paths.getDataAt(lower_bound_path_index) == path)
        {
            auto value_data = shared_data_values.getDataAt(lower_bound_path_index);
            ReadBufferFromMemory buf(value_data);
            dynamic_serialization->deserializeBinary(path_column, buf, getDefaultFormatSettings());
        }
        else
        {
            path_column.insertDefault();
        }
    }
}

ColumnObject::SortedPathsIterator::SortedPathsIterator(const ColumnObject & column_object_, size_t row_, bool skip_typed_nulls_)
    : column_object(column_object_)
    , typed_paths_it(column_object.sorted_typed_paths.begin())
    , typed_paths_end(column_object.sorted_typed_paths.end())
    , dynamic_paths_it(column_object.sorted_dynamic_paths.begin())
    , dynamic_paths_end(column_object.sorted_dynamic_paths.end())
    , row(row_)
    , skip_typed_nulls(skip_typed_nulls_)
{
    std::tie(shared_data_paths, shared_data_values) = column_object.getSharedDataPathsAndDefaultTypeValues();
    const auto & shared_data_offsets = column_object.getSharedDataOffsets();
    shared_data_it = shared_data_offsets[static_cast<ssize_t>(row) - 1];
    shared_data_end = shared_data_offsets[row];
    setCurrentPath();
}

void ColumnObject::SortedPathsIterator::next()
{
    switch (current_path_type)
    {
        case PathType::DYNAMIC:
            ++dynamic_paths_it;
            break;
        case PathType::TYPED:
            ++typed_paths_it;
            break;
        case PathType::SHARED_DATA:
            ++shared_data_it;
            break;
    }

    setCurrentPath();
}

int ColumnObject::SortedPathsIterator::compare(const SortedPathsIterator & rhs, int nan_direction_hint) const
{
    /// First, compare paths as strings.
    auto path = getCurrentPath();
    auto rhs_path = rhs.getCurrentPath();
    if (path != rhs_path)
        return path < rhs_path ? -1 : 1;

    /// If paths are equal, compare their values. When both values live in shared data they are
    /// already serialized in Dynamic binary form, so compare them directly via
    /// ColumnDynamic::compareSerializedValues (same order as the materializing path). Any other
    /// combination keeps the materializing path unchanged.
    if (!column_object.default_path_type && current_path_type == PathType::SHARED_DATA && rhs.current_path_type == PathType::SHARED_DATA)
        return ColumnDynamic::compareSerializedValues(getCurrentSharedDataValue(), rhs.getCurrentSharedDataValue(), nan_direction_hint);

    auto [column, n] = getCurrentPathColumnAndRow();
    auto [rhs_column, rhs_n] = rhs.getCurrentPathColumnAndRow();
    return column->compareAt(n, rhs_n, *rhs_column, nan_direction_hint);
}

bool ColumnObject::SortedPathsIterator::end()
{
    return typed_paths_it == typed_paths_end && dynamic_paths_it == dynamic_paths_end && shared_data_it == shared_data_end;
}

void ColumnObject::SortedPathsIterator::setCurrentPath()
{
    /// We have 3 sorted lists of paths - typed paths, dynamic paths and paths in shared data.
    /// We store iterators for each of these lists. Here we try to find the iterator with the lexicographically smallest path.

    /// Null in dynamic path is considered as absence of this path.
    if (column_object.default_path_type)
    {
        while (dynamic_paths_it != dynamic_paths_end && column_object.default_type_dynamic_paths_ptrs.find(*dynamic_paths_it)->second->isNullAt(row))
            ++dynamic_paths_it;
    }
    else
    {
        while (dynamic_paths_it != dynamic_paths_end && column_object.dynamic_paths_ptrs.find(*dynamic_paths_it)->second->isNullAt(row))
            ++dynamic_paths_it;
    }

    /// If requested, skip typed paths whose value is null (treat them as absent).
    if (skip_typed_nulls)
        while (typed_paths_it != typed_paths_end && column_object.typed_paths.find(*typed_paths_it)->second->isNullAt(row))
            ++typed_paths_it;

    std::array<std::pair<PathType, std::optional<std::string_view>>, 3> paths{
        std::pair{PathType::TYPED, typed_paths_it == typed_paths_end ? std::nullopt : std::optional<std::string_view>(*typed_paths_it)},
        std::pair{
            PathType::DYNAMIC, dynamic_paths_it == dynamic_paths_end ? std::nullopt : std::optional<std::string_view>(*dynamic_paths_it)},
        std::pair{
            PathType::SHARED_DATA,
            shared_data_it == shared_data_end ? std::nullopt
                                              : std::optional<std::string_view>(shared_data_paths->getDataAt(shared_data_it))},
    };

    auto min_path = std::ranges::min(
        paths,
        [](auto first_path, auto second_path)
        {
            if (!second_path.second)
                return true;

            if (!first_path.second)
                return false;

            return first_path.second < second_path.second;
        });

    if (min_path.second)
        current_path_type = min_path.first;
}

std::string_view ColumnObject::SortedPathsIterator::getCurrentPath() const
{
    switch (current_path_type)
    {
        case PathType::DYNAMIC:
            return *dynamic_paths_it;
        case PathType::TYPED:
            return *typed_paths_it;
        case PathType::SHARED_DATA:
            return shared_data_paths->getDataAt(shared_data_it);
    }
}

std::pair<ColumnPtr, size_t> ColumnObject::SortedPathsIterator::getCurrentPathColumnAndRow() const
{
    switch (current_path_type)
    {
        case PathType::DYNAMIC:
        {
            const auto & column = column_object.dynamic_paths.find(*dynamic_paths_it)->second;
            if (column_object.default_path_type)
                return ColumnObject::getDefaultTypeDynamicPathValuePtr(column, row);
            return {column, row};
        }
        case PathType::TYPED:
            return {column_object.typed_paths.find(*typed_paths_it)->second, row};
        case PathType::SHARED_DATA:
        {
            if (column_object.default_path_type)
                return {shared_data_values->getPtr(), shared_data_it};
            auto tmp_column = ColumnDynamic::create();
            tmp_column->reserve(1);
            ColumnObject::deserializeValueFromSharedData(assert_cast<const ColumnString *>(shared_data_values), shared_data_it, *tmp_column);
            return {std::move(tmp_column), 0};
        }
    }
};

std::string_view ColumnObject::SortedPathsIterator::getCurrentSharedDataValue() const
{
    return assert_cast<const ColumnString *>(shared_data_values)->getDataAt(shared_data_it);
}

ColumnObject::SortedPathsIterator::PathInfo ColumnObject::SortedPathsIterator::getCurrentPathInfo(bool materialize_shared_data_value) const
{
    PathInfo path_info;
    path_info.type = current_path_type;
    path_info.path = getCurrentPath();
    if (current_path_type != PathType::SHARED_DATA || materialize_shared_data_value || column_object.default_path_type)
        std::tie(path_info.column, path_info.row) = getCurrentPathColumnAndRow();
    return path_info;
}

void ColumnObject::SortedPathsIterator::serializeCurrentValueBinary(
    const UnorderedMapWithMemoryTracking<String, SerializationPtr> & typed_path_serializations,
    WriteBuffer & buf) const
{
    if (column_object.default_path_values_serialization && current_path_type != PathType::TYPED)
    {
        auto [column, n] = getCurrentPathColumnAndRow();
        if (!column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected NULL column in SortedPathsIterator for path '{}'", getCurrentPath());
        column_object.default_path_values_serialization->serializeBinary(*column, n, buf, getDefaultFormatSettings());
        return;
    }

    if (current_path_type == PathType::SHARED_DATA)
    {
        auto value_data = assert_cast<const ColumnString *>(shared_data_values)->getDataAt(shared_data_it);
        buf.write(value_data.data(), value_data.size());
        return;
    }

    if (current_path_type == PathType::DYNAMIC)
    {
        const auto & dynamic_col = assert_cast<const ColumnDynamic &>(
            *column_object.dynamic_paths.find(*dynamic_paths_it)->second);
        getDynamicSerialization()->serializeBinary(dynamic_col, row, buf, getDefaultFormatSettings());
        return;
    }

    chassert(current_path_type == PathType::TYPED);
    const IColumn & col = *column_object.typed_paths.find(*typed_paths_it)->second;
    auto ser_it = typed_path_serializations.find(String(*typed_paths_it));
    if (ser_it == typed_path_serializations.end())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "No serialization found for typed path '{}' in serializeCurrentValueBinary",
            *typed_paths_it);

    /// Write the value bare — no type tag — so the blob can be deserialized
    /// directly with the same serialization.
    ser_it->second->serializeBinary(col, row, buf, getDefaultFormatSettings());
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnObject::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnObject::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    /// We compare objects lexicographically like maps.
    const ColumnObject & rhs_object = assert_cast<const ColumnObject &>(rhs);
    /// Iterate over paths in both columns in sorted order.
    SortedPathsIterator it(*this, n);
    SortedPathsIterator rhs_it(rhs_object, m);

    while (!it.end() && !rhs_it.end())
    {
        auto cmp = it.compare(rhs_it, nan_direction_hint);
        if (cmp)
            return cmp;
        it.next();
        rhs_it.next();
    }

    if (it.end() && rhs_it.end())
        return 0;

    if (it.end())
        return -1;
    return 1;
}

void ColumnObject::repairDuplicatesInDynamicPathsAndSharedData(size_t offset, bool native_format)
{
    if (dynamic_paths.empty())
        return;

    /// First, check if all dynamic paths have correct sizes, just in case.
    /// `shared_data->size()` and `column->size()` go through `WrappedPtr::operator->` —
    /// access through the `const` view so the non-const path's `assumeMutableRef`
    /// `chassert(use_count() == 1)` does not fire for entries referenced from a substream cache.
    size_t expected_size = std::as_const(shared_data)->size();
    for (const auto & [path, column] : std::as_const(dynamic_paths))
    {
        if (column->size() != expected_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of dynamic path {}: {} != {}", path, column->size(), expected_size);
    }

    /// Second, iterate over paths in shared data and check if we have any path that is also present in dynamic paths.
    /// Use the `const` overloads (via `std::as_const`) so that the read-only inspection below does not go through
    /// `WrappedPtr::operator*`/`operator->` of the non-const path, which calls `assumeMutableRef` and
    /// `chassert(use_count() == 1)`. `shared_data` may be referenced from a substream cache after
    /// `deserializeBinaryBulkWithMultipleStreams` and have `use_count() > 1` at this point.
    const auto & shared_data_offsets = std::as_const(*this).getSharedDataOffsets();
    const auto [shared_data_paths, shared_data_values] = std::as_const(*this).getSharedDataPathsAndDefaultTypeValues();
    /// Remember the first row with duplicates if any. We will start repair from this row.
    std::optional<size_t> first_row_with_duplicates = std::nullopt;
    size_t size = shared_data_offsets.size();
    for (size_t i = offset; i < size; ++i)
    {
        size_t shared_data_start = shared_data_offsets[static_cast<ssize_t>(i) - 1];
        size_t shared_data_end = shared_data_offsets[i];
        for (size_t j = shared_data_start; j < shared_data_end; ++j)
        {
            if (dynamic_paths.contains(shared_data_paths->getDataAt(j)))
            {
                /// Duplicate is found, no need to iterate further, we need to start repair.
                first_row_with_duplicates = i;
                break;
            }
        }

        if (first_row_with_duplicates)
            break;
    }

    if (!first_row_with_duplicates)
        return;

    LOG_TRACE(getLogger("ColumnObject"), "Repair duplicates in Object column starting from row {}", *first_row_with_duplicates);

    /// During repair we create new shared data without duplicated dynamic paths
    /// update corresponding dynamic paths with values from shared data.
    /// Use the `const` view of `shared_data` for `cloneResized` so the call does not go through
    /// `WrappedPtr::operator->` -> `assumeMutableRef` when `shared_data` is referenced from a substream cache.
    auto new_shared_data = std::as_const(shared_data)->cloneResized(*first_row_with_duplicates);
    const auto [new_shared_data_paths, new_shared_data_values, new_shared_data_offsets] = getSharedDataPathsDefaultTypeValuesAndOffsets(*new_shared_data);
    new_shared_data_offsets->reserve(size);
    PathToColumnMap new_dynamic_paths;
    /// `dynamic_paths` entries may be referenced from a substream cache (`use_count() > 1`)
    /// after `deserializeBinaryBulkWithMultipleStreams`. Read them through the `const` view
    /// so that `WrappedPtr::operator->` does not go through `assumeMutableRef` with
    /// `chassert(use_count() == 1)`.
    const auto & const_dynamic_paths = std::as_const(dynamic_paths);
    for (size_t i = *first_row_with_duplicates; i < size; ++i)
    {
        size_t shared_data_start = shared_data_offsets[static_cast<ssize_t>(i) - 1];
        size_t shared_data_end = shared_data_offsets[i];
        for (size_t j = shared_data_start; j < shared_data_end; ++j)
        {
            auto path = shared_data_paths->getDataAt(j);
            auto it = const_dynamic_paths.find(path);
            if (it == const_dynamic_paths.end())
            {
                new_shared_data_paths->insertFrom(*shared_data_paths, j);
                new_shared_data_values->insertFrom(*shared_data_values, j);
            }
            /// We update dynamic path with value from shared data only if dynamic path is absent at this row.
            else if (it->second->isNullAt(i))
            {
                auto new_it = new_dynamic_paths.find(path);
                if (new_it == new_dynamic_paths.end())
                {
                    new_it = new_dynamic_paths.emplace(path, it->second->cloneResized(i)).first;
                    new_it->second->reserve(size);
                }

                if (default_path_type)
                    insertDefaultTypeDynamicPathValueFrom(assert_cast<ColumnVariant &>(*new_it->second), *shared_data_values, j);
                else
                    deserializeValueFromSharedData(assert_cast<const ColumnString *>(shared_data_values), j, *new_it->second);
            }
            /// Situation when both values in dynamic path and shared data are non-NULL should not be possible
            /// and we cannot repair it anyhow. The data itself is broken, so it is not a logical error.
            else if (default_path_type)
            {
                throw Exception(
                    native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
                    "Path {} is present both in dynamic paths and shared data and has two non-null values at the row {}",
                    path,
                    i);
            }
            else
            {
                auto value = assert_cast<const ColumnString *>(shared_data_values)->getDataAt(j);
                ReadBufferFromMemory buf(value);
                auto type_from_shared_data = decodeDataType(buf);
                if (!isNothing(type_from_shared_data))
                {
                    auto type_from_dynamic_path = dynamic_paths_ptrs.find(path)->second->getTypeAt(i);
                    throw Exception(
                        native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
                        "Path {} is present both in dynamic paths and shared data and has two non-null values at the row {}. "
                        "Value type in dynamic paths: {}. Value type in shared data: {}",
                        path,
                        i,
                        type_from_dynamic_path->getName(),
                        type_from_shared_data->getName());
                }
            }
        }

        new_shared_data_offsets->push_back(new_shared_data_paths->size());
        /// Update new dynamic paths that were not updated with value from shared data in this row.
        for (auto & [path, column] : new_dynamic_paths)
        {
            if (column->size() == i)
                column->insertFrom(*const_dynamic_paths.at(path), i);
        }
    }

    for (auto & [path, column] : new_dynamic_paths)
    {
        if (column->size() != size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of new dynamic path {}: {} != {}", path, column->size(), size);
        if (default_path_type)
            default_type_dynamic_paths_ptrs[path] = assert_cast<ColumnVariant *>(column.get());
        else
            dynamic_paths_ptrs[path] = assert_cast<ColumnDynamic *>(column.get());
        dynamic_paths[path] = std::move(column);
    }

    rebuildSortedDynamicPathColumns();

    if (new_shared_data->size() != size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of new shared data: {} != {}", new_shared_data->size(), size);
    shared_data = std::move(new_shared_data);
    /// Invalidate statistics because dynamic paths content changed.
    statistics.reset();
}

void ColumnObject::validateDynamicPathsSizes() const
{
    size_t expected_size = shared_data->size();
    for (const auto & [path, column] : dynamic_paths)
    {
        if (column->size() != expected_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of dynamic path {}: {} != {}", path, column->size(), expected_size);
    }
}

bool ColumnObject::isEmptyAt(size_t n, bool skip_null_typed_paths) const
{
    if (!typed_paths.empty())
    {
        if (!skip_null_typed_paths)
            /// If object column has at least 1 typed path, it will never be empty, because these paths always have values.
            return false;

        /// When skip_null_typed_paths is true, check each typed path individually:
        /// only non-NULL values count as present.
        for (const auto & [path, column] : typed_paths)
        {
            if (!column->isNullAt(n))
                return false;
        }
    }

    /// Check if all dynamic paths are absent at this row.
    if (default_path_type)
    {
        for (const auto & [path, column] : default_type_dynamic_paths_ptrs)
        {
            if (!column->isNullAt(n))
                return false;
        }
    }
    else
    {
        for (const auto & [path, column] : dynamic_paths_ptrs)
        {
            if (!column->isNullAt(n))
                return false;
        }
    }

    /// Check if there are no paths in shared data.
    return shared_data->isDefaultAt(n);
}

bool ColumnObject::hasNonEmptyRows(bool skip_null_typed_paths) const
{
    /// If object column has at least 1 typed path, it will never be empty, because these paths always have values.
    if (!skip_null_typed_paths && !typed_paths.empty())
        return true;

    for (size_t i = 0; i != size(); ++i)
    {
        if (!isEmptyAt(i, skip_null_typed_paths))
            return true;
    }

    return false;
}

}
